//! Native writer pages, row groups, finalization, and failure cleanup.

const std = @import("std");
const zarrow = @import("zarrow");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

fn roundtrip(allocator: std.mem.Allocator, compression: zarrow.Codec, groups: usize) !void {
    var source = try zarrow.openBuffer(allocator, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var fields: [7]zarrow.writer.Field = undefined;
    for (&fields, source.metadata.columns) |*field, column| {
        field.* = .{ .name = column.path[0], .physical_type = column.physical_type, .type_length = @intCast(column.type_length) };
    }
    var writer = try zarrow.writer.Writer.init(allocator, &output.writer, &fields, .{ .max_page_rows = 3, .compression = compression, .coalesce_pages = compression == .gzip });
    defer writer.deinit();
    for (0..groups) |_| {
        try writer.beginRowGroup(8);
        for (0..fields.len) |column| {
            var batch = try source.readColumn(allocator, 0, column, .{});
            defer batch.deinit(allocator);
            try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 2 });
            try writer.appendColumn(.{ .batch = &batch, .offset = 2, .len = 6 });
            try writer.endColumn();
        }
    }
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.finish());
    var reader = try zarrow.openBuffer(allocator, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, @intCast(8 * groups)), reader.metadata.num_rows);
    for (0..groups) |group| {
        for (0..fields.len) |column| {
            var expected = try source.readColumn(allocator, 0, column, .{});
            defer expected.deinit(allocator);
            var actual = try reader.readColumn(allocator, group, column, .{});
            defer actual.deinit(allocator);
            try std.testing.expectEqualSlices(u8, expected.value_bytes.items, actual.value_bytes.items);
            try std.testing.expectEqualSlices(u8, expected.validity_bits.items, actual.validity_bits.items);
            try std.testing.expectEqualSlices(u32, expected.offsets.items, actual.offsets.items);
            try std.testing.expectEqualSlices(u8, expected.bytes.items, actual.bytes.items);
        }
    }
}

fn nestedRoundtrip(allocator: std.mem.Allocator) !void {
    var source = try zarrow.openBuffer(allocator, support.fixtures.nested, .{});
    defer source.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zarrow.writer.Writer.initSchema(allocator, &output.writer, source.metadata.schema, .{ .max_page_rows = 2, .compression = .gzip });
    defer writer.deinit();
    try writer.beginRowGroup(4);
    for (0..source.metadata.columns.len) |column| {
        var batch = try source.readColumn(allocator, 0, column, .{});
        defer batch.deinit(allocator);
        try writer.appendLeaf(&batch);
        try writer.endColumn();
    }
    try writer.finish();
    var reader = try zarrow.openBuffer(allocator, output.written(), .{});
    defer reader.deinit();
    for (0..source.metadata.columns.len) |column| {
        var expected = try source.readColumn(allocator, 0, column, .{});
        defer expected.deinit(allocator);
        var actual = try reader.readColumn(allocator, 0, column, .{});
        defer actual.deinit(allocator);
        try std.testing.expectEqualSlices(u8, expected.value_bytes.items, actual.value_bytes.items);
        try std.testing.expectEqualSlices(u16, expected.def_levels.items, actual.def_levels.items);
        try std.testing.expectEqualSlices(u16, expected.rep_levels.items, actual.rep_levels.items);
    }
    var cursor = try zarrow.RowCursor.init(&reader, 0, 0, .{});
    defer cursor.deinit();
    var count: usize = 0;
    while (try cursor.next()) |row| {
        if (count == 3) try std.testing.expectEqualSlices(i32, &.{ 3, 0, 4 }, try row.values(i32));
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 4), count);
}

fn bufferedRoundtrip(allocator: std.mem.Allocator) !void {
    var source = try zarrow.openBuffer(allocator, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batches: [7]zarrow.Batch = @splat(.{});
    defer for (&batches) |*batch| batch.deinit(allocator);
    var fields: [7]zarrow.writer.Field = undefined;
    for (&batches, &fields, source.metadata.columns, 0..) |*batch, *field, column, i| {
        batch.* = try source.readColumn(allocator, 0, i, .{});
        field.* = .{ .name = column.path[0], .physical_type = column.physical_type, .type_length = @intCast(column.type_length), .utf8 = column.physical_type == .byte_array };
    }
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zarrow.writer.BufferedWriter.init(allocator, &output.writer, &fields, .{ .max_group_rows = 3 });
    defer writer.deinit();
    var offset: usize = 0;
    for ([_]usize{ 1, 2, 5 }) |count| {
        var views: [7]zarrow.BatchView = undefined;
        for (&views, &batches) |*view, *batch| view.* = .{ .batch = batch, .offset = offset, .len = count };
        try writer.append(&views);
        offset += count;
    }
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.finish());
    var reader = try zarrow.openBuffer(allocator, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 3), reader.metadata.row_groups.len);
    offset = 0;
    for (reader.metadata.row_groups, 0..) |group, index| {
        for (&batches, 0..) |*expected, column| {
            var actual = try reader.readColumn(allocator, index, column, .{});
            defer actual.deinit(allocator);
            for (0..actual.valueCount()) |i| {
                try std.testing.expectEqual(expected.isNull(offset + i), actual.isNull(i));
                switch (actual.physical_type) {
                    .boolean => try std.testing.expectEqual(expected.boolean(offset + i), actual.boolean(i)),
                    .byte_array, .fixed_len_byte_array => try std.testing.expectEqualSlices(u8, expected.byteArray(offset + i), actual.byteArray(i)),
                    else => {
                        const width: usize = if (actual.physical_type == .int32 or actual.physical_type == .float) 4 else 8;
                        try std.testing.expectEqualSlices(u8, expected.value_bytes.items[(offset + i) * width ..][0..width], actual.value_bytes.items[i * width ..][0..width]);
                    },
                }
            }
        }
        offset += @intCast(group.num_rows);
    }
    try std.testing.expectEqual(@as(usize, 8), offset);
}

test "[integration] - [buffered writer]: combines small batches and releases allocation failures" {
    try bufferedRoundtrip(gpa);
    try std.testing.checkAllAllocationFailures(gpa, bufferedRoundtrip, .{});
}

test "[integration] - [buffered writer]: byte limits split groups and sink failure prevents finish" {
    var source = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    const fields = [_]zarrow.writer.Field{.{ .name = "i32", .physical_type = .int32 }};
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zarrow.writer.BufferedWriter.init(gpa, &output.writer, &fields, .{ .max_group_rows = 10, .max_group_bytes = 10 });
    defer writer.deinit();
    try writer.append(&.{.{ .batch = &batch, .offset = 0, .len = 8 }});
    try writer.finish();
    var reader = try zarrow.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 4), reader.metadata.row_groups.len);
    for (reader.metadata.row_groups) |group| try std.testing.expectEqual(@as(i64, 2), group.num_rows);

    var storage: [4]u8 = undefined;
    var sink = std.Io.Writer.fixed(&storage);
    var failed = try zarrow.writer.BufferedWriter.init(gpa, &sink, &fields, .{});
    defer failed.deinit();
    try failed.append(&.{.{ .batch = &batch, .offset = 0, .len = 2 }});
    try std.testing.expectError(error.WriteFailed, failed.flush());
    try std.testing.expectError(error.InvalidState, failed.finish());
    try std.testing.expectError(error.InvalidState, failed.append(&.{.{ .batch = &batch, .offset = 0, .len = 1 }}));
}

test "[integration] - [buffered writer]: oversized rows fail and empty input finalizes" {
    var source = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 5, .{});
    defer batch.deinit(gpa);
    const fields = [_]zarrow.writer.Field{.{ .name = "s", .physical_type = .byte_array, .utf8 = true }};
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zarrow.writer.BufferedWriter.init(gpa, &output.writer, &fields, .{ .max_group_bytes = 32 });
    defer writer.deinit();
    try std.testing.expectError(error.InvalidBatch, writer.append(&.{}));
    try writer.append(&.{.{ .batch = &batch, .offset = 0, .len = 1 }});
    try std.testing.expectEqual(@as(usize, 1), writer.rows);
    try std.testing.expectError(error.GroupTooLarge, writer.append(&.{.{ .batch = &batch, .offset = 7, .len = 1 }}));
    try std.testing.expectError(error.InvalidState, writer.finish());

    var empty_output: std.Io.Writer.Allocating = .init(gpa);
    defer empty_output.deinit();
    var empty = try zarrow.writer.BufferedWriter.init(gpa, &empty_output.writer, &fields, .{});
    defer empty.deinit();
    try empty.finish();
    var reader = try zarrow.openBuffer(gpa, empty_output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 0), reader.metadata.num_rows);
}

test "[integration] - [buffered writer]: copies borrowed input and preserves rows after validation errors" {
    var source = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 5, .{});
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zarrow.writer.BufferedWriter.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false, .utf8 = true }}, .{});
    defer writer.deinit();
    try writer.append(&.{.{ .batch = &batch, .offset = 0, .len = 1 }});
    batch.bytes.items[0] = 0xff;
    try std.testing.expectError(error.InvalidBatch, writer.append(&.{.{ .batch = &batch, .offset = 0, .len = 1 }}));
    try std.testing.expectError(error.InvalidBatch, writer.append(&.{.{ .batch = &batch, .offset = 1, .len = 1 }}));
    try std.testing.expectEqual(@as(usize, 1), writer.rows);
    try writer.finish();
    var reader = try zarrow.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    var actual = try reader.readColumn(gpa, 0, 0, .{});
    defer actual.deinit(gpa);
    try std.testing.expectEqualStrings("a", actual.byteArray(0));
    try std.testing.expectEqual(@as(u16, 0), actual.max_definition_level);
}

test "[integration] - [writer]: preserves primitive bits and nulls across pages and groups" {
    try roundtrip(gpa, .uncompressed, 2);
    try roundtrip(gpa, .gzip, 2);
}

test "[failure] - [writer]: frees partial state on allocation failure" {
    try std.testing.checkAllAllocationFailures(gpa, roundtrip, .{ zarrow.Codec.uncompressed, @as(usize, 1) });
    try std.testing.checkAllAllocationFailures(gpa, roundtrip, .{ zarrow.Codec.gzip, @as(usize, 1) });
}

test "[failure] - [writer]: rejects incomplete columns and prevents finalization after sink failure" {
    var small: [10]u8 = undefined;
    var sink = std.Io.Writer.fixed(&small);
    var writer = try zarrow.writer.Writer.init(gpa, &sink, &.{.{ .name = "x", .physical_type = .int32 }}, .{});
    defer writer.deinit();
    try writer.beginRowGroup(8);
    try std.testing.expectError(error.RowCountMismatch, writer.endColumn());
    try std.testing.expectError(error.InvalidState, writer.finish());
    var reader = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    try std.testing.expectError(error.WriteFailed, writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 8 }));
    try std.testing.expectError(error.InvalidState, writer.finish());
}

test "[edge] - [writer]: finalizes an empty schema-valid file" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zarrow.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int32 }}, .{});
    defer writer.deinit();
    try writer.finish();
    var reader = try zarrow.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 0), reader.metadata.num_rows);
}

test "[integration] - [writer]: rejects nulls in required columns without emitting a page" {
    var source = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zarrow.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int32, .nullable = false }}, .{});
    defer writer.deinit();
    try writer.beginRowGroup(8);
    batch.null_slots = 1;
    batch.null_count = 1;
    batch.validity_bits.items[0] &= 0xfe;
    try std.testing.expectError(error.InvalidBatch, writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 8 }));
    try std.testing.expectEqual(@as(usize, 4), output.written().len);
    batch.null_slots = 0;
    batch.null_count = 0;
    batch.validity_bits.items[0] = 0xff;
    try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 8 });
    try writer.endColumn();
    try writer.finish();
    var reader = try zarrow.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(u16, 0), reader.metadata.columns[0].max_definition_level);
    var decoded = try reader.readColumn(gpa, 0, 0, .{});
    defer decoded.deinit(gpa);
    try std.testing.expectEqualSlices(i32, try batch.values(i32), try decoded.values(i32));
}

test "[failure] - [writer]: footer and flush failures prevent further writes" {
    const Failing = struct {
        fn drain(_: *std.Io.Writer, _: []const []const u8, _: usize) std.Io.Writer.Error!usize {
            return error.WriteFailed;
        }
        fn flush(_: *std.Io.Writer) std.Io.Writer.Error!void {
            return error.WriteFailed;
        }
    };
    var bytes: [4096]u8 = undefined;
    var footer_sink = std.Io.Writer.fixed(bytes[0..4]);
    var flush_sink: std.Io.Writer = .{ .buffer = &bytes, .vtable = &.{ .drain = Failing.drain, .flush = Failing.flush } };
    for ([_]*std.Io.Writer{ &footer_sink, &flush_sink }) |sink| {
        var writer = try zarrow.writer.Writer.init(gpa, sink, &.{.{ .name = "x", .physical_type = .int32 }}, .{});
        defer writer.deinit();
        try std.testing.expectError(error.WriteFailed, writer.finish());
        try std.testing.expectError(error.InvalidState, writer.finish());
        try std.testing.expectError(error.InvalidState, writer.beginRowGroup(1));
    }
}

test "[failure] - [writer]: rejects invalid UTF-8 before emission and bounds metadata" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 5, .{});
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zarrow.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .utf8 = true }}, .{ .max_row_groups = 1 });
    defer writer.deinit();
    try writer.beginRowGroup(8);
    batch.bytes.items[0] = 0xff;
    try std.testing.expectError(error.InvalidBatch, writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 8 }));
    try std.testing.expectEqual(@as(usize, 4), output.written().len);
    batch.bytes.items[0] = 'a';
    try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 8 });
    try writer.endColumn();
    try std.testing.expectError(error.MetadataTooLarge, writer.beginRowGroup(1));
    try writer.finish();

    var bounded = try zarrow.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array }}, .{ .max_footer_bytes = 1 });
    defer bounded.deinit();
    try std.testing.expectError(error.MetadataTooLarge, bounded.beginRowGroup(1));
    try std.testing.expectError(error.MetadataTooLarge, bounded.finish());
    try std.testing.expectError(error.InvalidState, bounded.finish());
}

test "[integration] - [nested writer]: preserves levels and records across page boundaries" {
    try nestedRoundtrip(gpa);
    try std.testing.checkAllAllocationFailures(gpa, nestedRoundtrip, .{});
}
