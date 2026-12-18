//! Arrow exchange: chunks moved out, arrays taken in, record streams, and the Arrow type of each
//! annotation.
//!
//! Streamed arrays are compared with `readRowGroupFields` for the same rows: validity, offsets from
//! the first row of the batch, and values, null slots included. Arrays have to stay valid after
//! their stream and their reader, so some tests hold them to the end.

const std = @import("std");
const zparq = @import("zparq");
const cells = @import("cells.zig");
const support = @import("support.zig");

const Arrow = zparq.arrow;
const RecordBatchReader = zparq.RecordBatchReader;
const Typed = support.Typed;
const gpa = std.testing.allocator;

fn roundtrip(allocator: std.mem.Allocator) !void {
    var reader = try zparq.openBuffer(allocator, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    for (0..reader.metadata.columns.len) |column| {
        var batch = try reader.readColumn(allocator, 0, column, .{});
        defer batch.deinit(allocator);
        var exported = try Arrow.exportBatch(allocator, &batch, "value");
        defer exported.deinit();
        try std.testing.expectEqual(@as(usize, 0), batch.valueCount());
        exported.array.offset = 1;
        exported.array.length = 5;
        exported.array.null_count = -1;
        var copied = try Arrow.importArray(allocator, &exported.array, &exported.schema);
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

fn recordStreamRows(allocator: std.mem.Allocator, reader: *const zparq.Reader, fields: []const usize, max_rows: usize) !i64 {
    var records: RecordBatchReader = try .init(allocator, reader, .{ .fields = fields, .max_rows = max_rows });
    var stream = Arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    var schema: Arrow.Schema = .{};
    if (stream.get_schema.?(&stream, &schema) != 0) return streamFailure(&stream);
    defer schema.release.?(&schema);
    const field_count = if (fields.len == 0) reader.metadata.schema[0].num_children else fields.len;
    try std.testing.expectEqual(@as(i64, @intCast(field_count)), schema.n_children);
    var rows: i64 = 0;
    while (true) {
        var array: Arrow.Array = .{};
        if (stream.get_next.?(&stream, &array) != 0) return streamFailure(&stream);
        const release = array.release orelse break;
        defer release(&array);
        try std.testing.expectEqual(schema.n_children, array.n_children);
        rows += array.length;
    }
    return rows;
}

fn streamFailure(stream: *Arrow.Stream) anyerror {
    if (std.mem.eql(u8, std.mem.span(stream.get_last_error.?(stream).?), "OutOfMemory")) return error.OutOfMemory;
    return error.TestUnexpectedResult;
}

fn expectStreamMatchesRecords(reader: *zparq.Reader, group: usize) !void {
    var whole = try zparq.readRowGroup(gpa, reader, group);
    defer whole.deinit();
    var records: RecordBatchReader = try .init(gpa, reader, .{ .row_groups = &.{group}, .max_rows = 1000 });
    defer records.deinit();
    var schema = try records.arrowSchema();
    defer schema.release.?(&schema);
    try std.testing.expect(cells.isType(&whole.schema, &schema));
    var row: usize = 0;
    while (try records.nextArray()) |next| {
        var array = next;
        defer array.release.?(&array);
        try std.testing.expect(cells.countsNulls(&schema, &array));
        try expectRows(&whole, row, &array);
        row += @intCast(array.length);
    }
    try std.testing.expectEqual(whole.array.length, @as(i64, @intCast(row)));
}

fn expectRows(whole: *const Arrow.Export, first: usize, array: *const Arrow.Array) !void {
    try std.testing.expectEqual(null, cells.difference(.of(&whole.schema, &whole.array, first), .of(&whole.schema, array, 0), @intCast(array.length), null));
}

test "[regression] - [record stream]: a flat leaf beside a list in one struct streams the record tree's rows" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.struct_list, .{});
    defer reader.deinit();
    try expectStreamMatchesRecords(&reader, 0);
}

fn foreignArrayRelease(array: *Arrow.Array) callconv(.c) void {
    array.release = null;
}

fn foreignSchemaRelease(schema: *Arrow.Schema) callconv(.c) void {
    schema.release = null;
}

fn foreign(typed: *Typed) *Typed {
    typed.array.release = foreignArrayRelease;
    typed.schema.release = foreignSchemaRelease;
    return typed;
}

fn importOf(typed: *const Typed) !zparq.ColumnChunk {
    defer std.debug.assert(typed.array.release != null and typed.schema.release != null);
    return Arrow.importArray(gpa, &typed.array, &typed.schema);
}

fn expectTexts(expected: []const ?[]const u8, batch: *const zparq.ColumnChunk) !void {
    try std.testing.expectEqual(expected.len, batch.valueCount());
    for (expected, 0..) |text, i| {
        try std.testing.expectEqual(text == null, batch.isNull(i));
        if (text) |bytes| try std.testing.expectEqualStrings(bytes, batch.byteArray(i));
    }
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
    var exported = try Arrow.exportBatch(gpa, &batch, "integers");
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
    var page = [_]i64{ 4, -5, 6 };
    var batch: zparq.ColumnChunk = .{ .physical_type = .int64, .len = 3, .value_count = 3, .row_count = 3, .borrowed_values = std.mem.sliceAsBytes(&page) };
    defer batch.deinit(gpa);
    var exported = try Arrow.exportBatch(gpa, &batch, "lent");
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
    const records: RecordBatchReader = try .init(gpa, &reader, .{ .max_rows = 3 });
    var stream = try Arrow.exportRecordStream(records);
    defer if (stream.release) |release| release(&stream);
    var schema: Arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.release.?(&schema);
    var first: Arrow.Array = .{};
    defer if (first.release) |release| release(&first);
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &first));
    var second: Arrow.Array = .{};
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
    var records: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{1} });
    var exported = (try records.nextArrow()) orelse return error.TestUnexpectedResult;
    records.deinit();
    try std.testing.expectEqualStrings("+s", std.mem.span(exported.schema.format.?));
    var copied = try Arrow.importArray(gpa, exported.array.children.?[0], exported.schema.children.?[0]);
    defer copied.deinit(gpa);
    exported.schema.release.?(&exported.schema);
    try std.testing.expect(exported.array.release != null);
    try std.testing.expectEqual(@as(i32, 1), (try copied.values(i32))[0]);
    exported.array.release.?(&exported.array);
}

test "[integration] - [Arrow stream]: projects fields in the requested order and ends with a null release" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    const records: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{ 1, 0 }, .max_rows = 2 });
    var stream = try Arrow.exportRecordStream(records);
    defer stream.release.?(&stream);
    var schema: Arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.release.?(&schema);
    try std.testing.expectEqualStrings("point", std.mem.span(schema.children.?[0].name.?));
    try std.testing.expectEqualStrings("list_i32", std.mem.span(schema.children.?[1].name.?));
    var rows: i64 = 0;
    var batches: usize = 0;
    while (true) {
        var array: Arrow.Array = .{};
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
    const records: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{ 3, 0 }, .max_rows = 1000 });
    var stream = try Arrow.exportRecordStream(records);
    defer stream.release.?(&stream);
    var url_nulls: i64 = 0;
    while (true) {
        var array: Arrow.Array = .{};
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

test "[integration] - [Arrow stream]: every fixture streams the same arrays as readRowGroup" {
    inline for (comptime support.fixtureNames()) |name| {
        var reader = try zparq.openBuffer(gpa, @field(support.fixtures, name), .{});
        defer reader.deinit();
        for (0..reader.metadata.row_groups.len) |group| try expectStreamMatchesRecords(&reader, group);
    }
}

test "[regression] - [Arrow stream]: a required field has no nulls, not even in the null rows of its struct" {
    var null_structs: i64 = 0;
    inline for (comptime support.fixtureNames()) |name| {
        var reader = try zparq.openBuffer(gpa, @field(support.fixtures, name), .{});
        defer reader.deinit();
        for (0..reader.metadata.row_groups.len) |group| {
            var whole = try zparq.readRowGroup(gpa, &reader, group);
            defer whole.deinit();
            null_structs += try expectNoNullsInRequired(&whole.schema, &whole.array);
        }
    }
    try std.testing.expect(null_structs > 0);
}

fn expectNoNullsInRequired(schema: *const Arrow.Schema, array: *const Arrow.Array) !i64 {
    if (schema.n_children == 0) return 0;
    var null_structs = if (std.mem.eql(u8, std.mem.span(schema.format.?), "+s")) array.null_count else 0;
    for (schema.children.?[0..@intCast(schema.n_children)], array.children.?) |field, child| {
        const nullable_flag = 2;
        if (field.flags & nullable_flag == 0) {
            try std.testing.expectEqual(0, child.null_count);
            if (child.n_buffers > 0) try std.testing.expectEqual(null, child.buffers.?[0]);
        }
        null_structs += try expectNoNullsInRequired(field, child);
    }
    return null_structs;
}

test "[failure] - [Arrow stream]: the row comparison finds rows that start one row late" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var whole = try zparq.readRowGroup(gpa, &reader, 0);
    defer whole.deinit();
    const rows: usize = @intCast(whole.array.length);
    try std.testing.expectEqual(null, cells.difference(.of(&whole.schema, &whole.array, 0), .of(&whole.schema, &whole.array, 0), rows, null));
    try std.testing.expectEqual(0, cells.difference(.of(&whole.schema, &whole.array, 1), .of(&whole.schema, &whole.array, 0), rows - 1, null));
}

test "[unit] - [Arrow arrays]: a null column has no buffer, at the top or in a struct" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 2 },
        .{ .name = "top", .physical_type = .int32, .repetition = .optional, .logical_type = .unknown },
        .{ .name = "struct", .repetition = .optional, .num_children = 1 },
        .{ .name = "field", .physical_type = .int32, .repetition = .optional, .logical_type = .unknown },
    };
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var leaves: [2]zparq.ColumnChunk = undefined;
    for (&leaves, [_][3]u16{ .{ 0, 0, 0 }, .{ 1, 0, 1 } }, 1..) |*leaf, levels, deepest| {
        leaf.* = try support.columnOf(arena.allocator(), ?i32, &.{ null, null, null });
        leaf.max_definition_level = @intCast(deepest);
        try leaf.def_levels.appendSlice(arena.allocator(), &levels);
    }
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try support.writeLeaves(gpa, &output.writer, &schema, .{}, &leaves);
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    var stream: RecordBatchReader = try .init(gpa, &reader, .{});
    defer stream.deinit();
    var array = (try stream.nextArray()).?;
    defer array.release.?(&array);
    const in_struct = array.children.?[1];
    try std.testing.expectEqual(@as(i64, 1), in_struct.null_count);
    for ([_]*const Arrow.Array{ array.children.?[0], in_struct.children.?[0] }) |nulls| {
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
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var leaves: [2]zparq.ColumnChunk = undefined;
    for (&leaves, [_][5]u16{ .{ 2, 2, 0, 1, 2 }, .{ 3, 2, 0, 1, 3 } }, 3..) |*leaf, levels, deepest| {
        leaf.* = try support.columnOf(arena.allocator(), ?i32, &.{ null, null, null });
        leaf.max_definition_level = @intCast(deepest);
        leaf.max_repetition_level = 1;
        leaf.element_definition_level = 2;
        leaf.len = 5;
        leaf.row_count = 4;
        leaf.null_entries = 5;
        try leaf.def_levels.appendSlice(arena.allocator(), &levels);
        try leaf.rep_levels.appendSlice(arena.allocator(), &.{ 0, 1, 0, 0, 0 });
    }
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try support.writeLeaves(gpa, &output.writer, &schema, .{}, &leaves);
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    for ([_]usize{ 65_536, 1 }) |rows| {
        var stream: RecordBatchReader = try .init(gpa, &reader, .{ .max_rows = rows });
        defer stream.deinit();
        var elements: i64 = 0;
        while (try stream.nextArray()) |next| {
            var array = next;
            defer array.release.?(&array);
            const lists = array.children.?[0];
            const structs = array.children.?[1].children.?[0];
            elements += lists.children.?[0].length;
            for ([_]*const Arrow.Array{ lists.children.?[0], structs.children.?[0] }) |nulls| {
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
    for (0..3) |group| try expectStreamMatchesRecords(&reader, group);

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
    var narrow: RecordBatchReader = try .init(gpa, &reader, .{});
    defer narrow.deinit();
    var wide: RecordBatchReader = try .init(gpa, &reader, .{ .large_offsets = true });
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
    var dictionary: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{0}, .dictionary_fields = &.{0}, .large_offsets = true });
    defer dictionary.deinit();
    var dictionary_schema = try dictionary.arrowSchema();
    defer dictionary_schema.release.?(&dictionary_schema);
    try std.testing.expectEqualStrings("u", std.mem.span(dictionary_schema.children.?[0].dictionary.?.format.?));

    var views: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{0}, .view_fields = &.{0}, .large_offsets = true });
    defer views.deinit();
    var view_schema = try views.arrowSchema();
    defer view_schema.release.?(&view_schema);
    try std.testing.expectEqualStrings("vu", std.mem.span(view_schema.children.?[0].format.?));
}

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
    for ([_][]const usize{ &.{1}, &.{} }) |fields| {
        var counting: CountingAllocator = .{ .backing = gpa };
        var records: RecordBatchReader = try .init(counting.allocator(), &reader, .{ .fields = fields, .max_rows = 1 });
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
    var records: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{ 0, 1 }, .max_rows = 1 });
    defer records.deinit();
    var held: std.ArrayList(Arrow.Array) = .empty;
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
    for (held.items, starts.items) |*array, first| try expectRows(&expected, first, array);
}

test "[integration] - [Arrow stream]: arrays released between next, rewind, and deinit leave no storage" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var expected = try zparq.readRowGroupFields(gpa, &reader, 0, &.{ 0, 1 });
    defer expected.deinit();
    var records: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{ 0, 1 }, .max_rows = 2 });
    var first = (try records.nextArray()) orelse return error.TestUnexpectedResult;
    var second = (try records.nextArray()) orelse return error.TestUnexpectedResult;
    first.release.?(&first);
    records.rewind();
    var third = (try records.nextArray()) orelse return error.TestUnexpectedResult;
    try expectRows(&expected, 0, &third);
    records.deinit();
    try expectRows(&expected, 2, &second);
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
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const at_an_odd_address = 1;
    var raw: [13]u8 align(4) = @splat(0);
    const slots: *align(1) [3]u32 = @ptrCast(raw[at_an_odd_address..]);
    slots.* = .{ 99, 0xffffffff, 7 };
    var numbers = try importOf(foreign(try .make(a, "I", "", 2, &.{ null, slots }, .{ .offset = 1 })));
    defer numbers.deinit(gpa);
    try support.expectValues(u32, &.{ 0xffffffff, 7 }, try numbers.values(u32));

    const binary = foreign(try .make(a, "z", "", 2, &.{ null, slots, "_abcde" }, .{}));
    slots.* = .{ 1, 3, 6 };
    var copied = try importOf(binary);
    defer copied.deinit(gpa);
    try expectTexts(&.{ "ab", "cde" }, &copied);
    for ([_][3]u32{ .{ 1, 3, 2 }, .{ std.math.maxInt(u32), 3, 6 } }) |offsets| {
        slots.* = offsets;
        try std.testing.expectError(error.InvalidArray, importOf(binary));
    }
}

test "[integration] - [Arrow import]: copies 64-bit offsets, sliced, and refuses those that decrease, are negative, or exceed 32 bits" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var offsets = [_]i64{ 1, 3, 6 };
    var binary = try importOf(foreign(try .make(a, "Z", "", 2, &.{ null, &offsets, "_abcde" }, .{})));
    defer binary.deinit(gpa);
    try expectTexts(&.{ "ab", "cde" }, &binary);
    var text = try importOf(foreign(try .make(a, "U", "", 1, &.{ null, &offsets, "_abcde" }, .{ .offset = 1 })));
    defer text.deinit(gpa);
    try expectTexts(&.{"cde"}, &text);

    const refused = foreign(try .make(a, "U", "", 2, &.{ null, &offsets, "_abcde" }, .{}));
    for ([_][3]i64{ .{ -1, 3, 6 }, .{ 0, 3, 2 }, .{ 0, 3, 1 << 32 } }, [_]anyerror{ error.InvalidArray, error.InvalidArray, error.OffsetOverflow }) |wrong, err| {
        offsets = wrong;
        try std.testing.expectError(err, importOf(refused));
    }
}

test "[integration] - [Arrow import]: reads string and binary views, inline and in data buffers" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const views = foreign(try .viewsOfTwoBuffers(arena.allocator(), "vu", ""));
    var whole = try importOf(views);
    defer whole.deinit(gpa);
    try expectTexts(&Typed.in_two_buffers, &whole);
    views.schema.format = "vz";
    views.array.offset = 1;
    views.array.length = 3;
    var sliced = try importOf(views);
    defer sliced.deinit(gpa);
    try expectTexts(Typed.in_two_buffers[1..], &sliced);
}

test "[failure] - [Arrow import]: refuses views that name data outside their buffers" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const views = foreign(try .texts(arena.allocator(), "vu", "", &.{"0123456789abcdefgh"}));
    var batch = try importOf(views);
    batch.deinit(gpa);
    const view: *cells.View = @ptrCast(@alignCast(@constCast(views.array.buffers.?[1].?)));
    const right = view.*;
    view.offset = 4;
    try std.testing.expectError(error.InvalidArray, importOf(views));
    view.* = right;
    view.buffer = 1;
    try std.testing.expectError(error.InvalidArray, importOf(views));
    views.array.n_buffers = 3;
    try std.testing.expectError(error.InvalidArray, importOf(views));
}

test "[failure] - [Arrow import]: rejects inconsistent descriptors without consuming release" {
    const validity = [_]u8{0};
    const values = [_]i32{ 1, 2 };
    const buffers = [_]?*const anyopaque{ &validity, &values };
    const original: Arrow.Array = .{ .length = 2, .null_count = 2, .n_buffers = 2, .buffers = &buffers, .release = foreignArrayRelease };
    const schema: Arrow.Schema = .{ .format = "i", .release = foreignSchemaRelease };
    var all_null = try Arrow.importArray(gpa, &original, &schema);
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
        try std.testing.expectError(error.InvalidArray, Arrow.importArray(gpa, &array, &schema));
        try std.testing.expect(array.release != null);
    }
    var empty = original;
    empty.length = 0;
    empty.null_count = 0;
    var imported = try Arrow.importArray(gpa, &empty, &schema);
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
    try std.testing.expectError(error.DenseLayout, Arrow.exportBatch(gpa, &dense, "value"));
    try support.expectValues(i32, &.{ 1, -2, 3, -4, 5, -6, 7, -8 }, try dense.values(i32));

    const values = [_]i32{ 1, 2 };
    const buffers = [_]?*const anyopaque{ null, &values };
    var array: Arrow.Array = .{ .length = 2, .n_buffers = 2, .buffers = &buffers, .release = foreignArrayRelease };
    var schema: Arrow.Schema = .{ .format = "y", .release = foreignSchemaRelease };
    try std.testing.expectError(error.UnsupportedType, Arrow.importArray(gpa, &array, &schema));
    schema.format = "w:0";
    try std.testing.expectError(error.UnsupportedType, Arrow.importArray(gpa, &array, &schema));
    schema.format = "i";
    array.length = std.math.maxInt(i64);
    array.offset = std.math.maxInt(i64);
    try std.testing.expectError(error.InvalidArray, Arrow.importArray(gpa, &array, &schema));
    try std.testing.expect(array.release != null and schema.release != null);
}

test "[edge] - [Arrow records]: an unrecognized logical annotation reads the physical type" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    try std.testing.expectEqualStrings("i32", reader.metadata.schema[2].name);
    reader.metadata.schema[2].logical_type = .{ .unrecognized = 20 };
    var record = try zparq.readRowGroup(gpa, &reader, 0);
    defer record.deinit();
    try std.testing.expectEqualStrings("i", std.mem.span(record.schema.children.?[1].format.?));
    try std.testing.expectEqual(@as(i64, 8), record.array.children.?[1].length);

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

fn expectFormat(reader: *zparq.Reader, expected: []const u8) !void {
    var record = try zparq.readRowGroup(gpa, reader, 0);
    defer record.deinit();
    try std.testing.expectEqualStrings(expected, std.mem.span(record.schema.children.?[5].format.?));
}

test "[edge] - [Arrow records]: VARIANT, GEOMETRY, GEOGRAPHY, FILE, and unknown labels read the physical type" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    try std.testing.expectEqual(.utf8, reader.metadata.schema[6].converted_type.?);
    reader.metadata.schema[6].converted_type = null;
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

test "[failure] - [Arrow records]: refuses unsupported group annotations and a list without a repeated field" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    const schema = reader.metadata.schema;
    try std.testing.expectEqualStrings("list_i32", schema[1].name);
    try std.testing.expectEqualStrings("point", schema[4].name);

    schema[4].logical_type = .json;
    try std.testing.expectError(error.UnsupportedLogicalType, zparq.readRowGroup(gpa, &reader, 0));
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
