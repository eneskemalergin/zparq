//! Native writer pages, row groups, finalization, and failure cleanup.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

/// Only the writer takes `allocator`, so an allocation sweep over this round
/// trip fails writer allocations; the source and verification reads use `gpa`.
fn roundtrip(allocator: std.mem.Allocator, options: zparq.writer.WriterOptions, groups: usize) !void {
    var source = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var fields: [7]zparq.writer.Field = undefined;
    for (&fields, source.metadata.columns) |*field, column| {
        field.* = .{ .name = column.path[0], .physical_type = column.physical_type, .type_length = @intCast(column.type_length) };
    }
    var writer = try zparq.writer.Writer.init(allocator, &output.writer, &fields, options);
    defer writer.deinit();
    for (0..groups) |_| {
        try writer.beginRowGroup(8);
        for (0..fields.len) |column| {
            var batch = try source.readColumn(gpa, 0, column, .{});
            defer batch.deinit(gpa);
            try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 2 });
            try writer.appendColumn(.{ .batch = &batch, .offset = 2, .len = 6 });
            try writer.endColumn();
        }
    }
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.finish());
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, @intCast(8 * groups)), reader.metadata.num_rows);
    for (0..groups) |group| {
        for (0..fields.len) |column| {
            var expected = try source.readColumn(gpa, 0, column, .{});
            defer expected.deinit(gpa);
            var actual = try reader.readColumn(gpa, group, column, .{});
            defer actual.deinit(gpa);
            try support.expectSameBatch(&expected, &actual);
        }
    }
}

fn nestedRoundtrip(allocator: std.mem.Allocator, options: zparq.writer.WriterOptions) !void {
    var source = try zparq.openBuffer(allocator, support.fixtures.nested, .{});
    defer source.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(allocator, &output.writer, source.metadata.schema, options);
    defer writer.deinit();
    try writer.beginRowGroup(4);
    for (0..source.metadata.columns.len) |column| {
        var batch = try source.readColumn(allocator, 0, column, .{});
        defer batch.deinit(allocator);
        try writer.appendLeaf(&batch);
        try writer.endColumn();
    }
    try writer.finish();
    var reader = try zparq.openBuffer(allocator, output.written(), .{});
    defer reader.deinit();
    for (0..source.metadata.columns.len) |column| {
        var expected = try source.readColumn(allocator, 0, column, .{});
        defer expected.deinit(allocator);
        var actual = try reader.readColumn(allocator, 0, column, .{});
        defer actual.deinit(allocator);
        try std.testing.expectEqual(expected.len, actual.len);
        try std.testing.expectEqualDeep(expected.definitionLevels(), actual.definitionLevels());
        try std.testing.expectEqualDeep(expected.repetitionLevels(), actual.repetitionLevels());
        switch (expected.physical_type) {
            .int32 => try support.expectValues(i32, try expected.values(i32), try actual.values(i32)),
            .double => try support.expectValues(f64, try expected.values(f64), try actual.values(f64)),
            else => return error.TestUnexpectedResult,
        }
    }
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .fields = &.{0}, .max_rows = 1 });
    defer stream.deinit();
    var count: usize = 0;
    while (try stream.next()) |batch| {
        if (count == 3) try support.expectValues(i32, &.{ 3, 0, 4 }, try batch.columns[0].batch.values(i32));
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 4), count);
}

/// Writes the eight rows of `flat_plain` as three row groups through a buffered
/// writer that takes `allocator`; the file goes to `output`, which uses gpa.
fn bufferedWrite(allocator: std.mem.Allocator, output: *std.Io.Writer.Allocating) !void {
    var source = try zparq.openBuffer(allocator, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batches: [7]zparq.ColumnChunk = @splat(.{});
    defer for (&batches) |*batch| batch.deinit(allocator);
    var fields: [7]zparq.writer.Field = undefined;
    for (&batches, &fields, source.metadata.columns, 0..) |*batch, *field, column, i| {
        batch.* = try source.readColumn(allocator, 0, i, .{});
        field.* = .{ .name = column.path[0], .physical_type = column.physical_type, .type_length = @intCast(column.type_length), .utf8 = column.physical_type == .byte_array };
    }
    var writer = try zparq.writer.BufferedWriter.init(allocator, &output.writer, &fields, .{ .max_group_rows = 3 });
    defer writer.deinit();
    var offset: usize = 0;
    for ([_]usize{ 1, 2, 5 }) |count| {
        var views: [7]zparq.ColumnView = undefined;
        for (&views, &batches) |*view, *batch| view.* = .{ .batch = batch, .offset = offset, .len = count };
        try writer.writeBatch(&views);
        offset += count;
    }
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.finish());
}

/// Reads row group `index` of `bytes`, which hold the rows of `flat_plain`, and
/// checks its values against the fixture. The reader takes `allocator`; the
/// fixture and the expected values use gpa.
fn bufferedReadGroup(allocator: std.mem.Allocator, bytes: []const u8, index: usize) !void {
    var source = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batches: [7]zparq.ColumnChunk = @splat(.{});
    defer for (&batches) |*batch| batch.deinit(gpa);
    for (&batches, 0..) |*batch, i| batch.* = try source.readColumn(gpa, 0, i, .{});
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var offset: usize = 0;
    for (reader.metadata.row_groups[0..index]) |group| offset += @intCast(group.num_rows);
    for (&batches, 0..) |*expected, column| {
        var actual = try reader.readColumn(allocator, index, column, .{});
        defer actual.deinit(allocator);
        for (0..actual.valueCount()) |i| {
            try std.testing.expectEqual(expected.isNull(offset + i), actual.isNull(i));
            switch (actual.physical_type) {
                .boolean => try std.testing.expectEqual(expected.boolean(offset + i), actual.boolean(i)),
                .byte_array, .fixed_len_byte_array => try std.testing.expectEqualSlices(u8, expected.byteArray(offset + i), actual.byteArray(i)),
                .int32 => try std.testing.expectEqual((try expected.values(i32))[offset + i], (try actual.values(i32))[i]),
                .int64 => try std.testing.expectEqual((try expected.values(i64))[offset + i], (try actual.values(i64))[i]),
                .float => try std.testing.expectEqual(@as(u32, @bitCast((try expected.values(f32))[offset + i])), @as(u32, @bitCast((try actual.values(f32))[i]))),
                .double => try std.testing.expectEqual(@as(u64, @bitCast((try expected.values(f64))[offset + i])), @as(u64, @bitCast((try actual.values(f64))[i]))),
                else => return error.TestUnexpectedResult,
            }
        }
    }
}

/// Checks that `bytes` holds three row groups of the eight rows, and every group's values.
fn bufferedReadAll(allocator: std.mem.Allocator, bytes: []const u8) !void {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 3), reader.metadata.row_groups.len);
    try std.testing.expectEqual(@as(i64, 8), reader.metadata.num_rows);
    for (0..3) |index| try bufferedReadGroup(allocator, bytes, index);
}

test "[integration] - [buffered writer]: combines small batches" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try bufferedWrite(gpa, &output);
    try bufferedReadAll(gpa, output.written());
}

fn bufferedWriteOnce(allocator: std.mem.Allocator) !void {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try bufferedWrite(allocator, &output);
}

test "[failure] - [buffered writer]: releases allocation failures while writing" {
    try std.testing.checkAllAllocationFailures(gpa, bufferedWriteOnce, .{});
}

test "[failure] - [buffered writer]: releases allocation failures while reading the first row group" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try bufferedWrite(gpa, &output);
    try std.testing.checkAllAllocationFailures(gpa, bufferedReadGroup, .{ output.written(), @as(usize, 0) });
}

test "[failure] - [buffered writer]: releases allocation failures while reading the middle row group" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try bufferedWrite(gpa, &output);
    try std.testing.checkAllAllocationFailures(gpa, bufferedReadGroup, .{ output.written(), @as(usize, 1) });
}

test "[failure] - [buffered writer]: releases allocation failures while reading the last row group" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try bufferedWrite(gpa, &output);
    try std.testing.checkAllAllocationFailures(gpa, bufferedReadGroup, .{ output.written(), @as(usize, 2) });
}

test "[integration] - [buffered writer]: byte limits split groups and sink failure prevents finish" {
    var source = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    const fields = [_]zparq.writer.Field{.{ .name = "i32", .physical_type = .int32 }};
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.BufferedWriter.init(gpa, &output.writer, &fields, .{ .max_group_rows = 10, .max_group_bytes = 10 });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 8 }});
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 4), reader.metadata.row_groups.len);
    for (reader.metadata.row_groups) |group| try std.testing.expectEqual(@as(i64, 2), group.num_rows);

    var storage: [4]u8 = undefined;
    var sink = std.Io.Writer.fixed(&storage);
    var failed = try zparq.writer.BufferedWriter.init(gpa, &sink, &fields, .{});
    defer failed.deinit();
    try failed.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 2 }});
    try std.testing.expectError(error.WriteFailed, failed.flush());
    try std.testing.expectError(error.InvalidState, failed.finish());
    try std.testing.expectError(error.InvalidState, failed.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 1 }}));
}

test "[integration] - [buffered writer]: oversized rows fail and empty input finalizes" {
    var source = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 5, .{});
    defer batch.deinit(gpa);
    const fields = [_]zparq.writer.Field{.{ .name = "s", .physical_type = .byte_array, .utf8 = true }};
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.BufferedWriter.init(gpa, &output.writer, &fields, .{ .max_group_bytes = 32 });
    defer writer.deinit();
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(&.{}));
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 1 }});
    try std.testing.expectEqual(@as(u64, 1), writer.group.rows);
    try std.testing.expectError(error.GroupTooLarge, writer.writeBatch(&.{.{ .batch = &batch, .offset = 7, .len = 1 }}));
    try std.testing.expectError(error.InvalidState, writer.finish());

    var empty_output: std.Io.Writer.Allocating = .init(gpa);
    defer empty_output.deinit();
    var empty = try zparq.writer.BufferedWriter.init(gpa, &empty_output.writer, &fields, .{});
    defer empty.deinit();
    try empty.finish();
    var reader = try zparq.openBuffer(gpa, empty_output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 0), reader.metadata.num_rows);
}

test "[integration] - [buffered writer]: copies borrowed input and preserves rows after validation errors" {
    var source = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 5, .{});
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.BufferedWriter.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false, .utf8 = true }}, .{});
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 1 }});
    batch.bytes.items[0] = 0xff;
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 1 }}));
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(&.{.{ .batch = &batch, .offset = 1, .len = 1 }}));
    try std.testing.expectEqual(@as(u64, 1), writer.group.rows);
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    var actual = try reader.readColumn(gpa, 0, 0, .{});
    defer actual.deinit(gpa);
    try std.testing.expectEqualStrings("a", actual.byteArray(0));
    try std.testing.expectEqual(@as(u16, 0), actual.max_definition_level);
}

test "[integration] - [writer]: preserves primitive bits and nulls across pages and groups" {
    try roundtrip(gpa, .{ .max_page_rows = 3 }, 2);
    try roundtrip(gpa, .{ .max_page_rows = 3, .coalesce_pages = true }, 2);
    try roundtrip(gpa, .{ .max_page_rows = 3, .compression = .gzip }, 2);
    try roundtrip(gpa, .{ .max_page_rows = 3, .compression = .gzip, .coalesce_pages = true }, 2);
}

test "[integration] - [writer]: round-trips every codec in both page versions" {
    const codecs = [_]zparq.Codec{ .uncompressed, .snappy, .gzip, .zstd, .lz4, .lz4_raw, .brotli };
    for (codecs) |codec| for ([_]zparq.writer.PageVersion{ .v1, .v2 }) |version| {
        try roundtrip(gpa, .{ .max_page_rows = 3, .compression = codec, .page_version = version }, 2);
        try roundtrip(gpa, .{ .max_page_rows = 3, .compression = codec, .page_version = version, .coalesce_pages = true }, 1);
    };
}

test "[integration] - [writer]: round-trips the codec levels at both ends of their range" {
    try roundtrip(gpa, .{ .max_page_rows = 3, .compression = .zstd, .compression_level = 1 }, 1);
    try roundtrip(gpa, .{ .max_page_rows = 3, .compression = .zstd, .compression_level = 22, .page_version = .v2 }, 1);
    try roundtrip(gpa, .{ .max_page_rows = 3, .compression = .brotli, .compression_level = 0 }, 1);
    try roundtrip(gpa, .{ .max_page_rows = 3, .compression = .brotli, .compression_level = 11, .page_version = .v2 }, 1);
}

test "[failure] - [writer]: frees partial state on allocation failure" {
    const options = [_]zparq.writer.WriterOptions{
        .{ .max_page_rows = 3, .compression = .uncompressed },
        .{ .max_page_rows = 3, .compression = .gzip, .coalesce_pages = true },
        .{ .max_page_rows = 3, .compression = .zstd, .page_version = .v2 },
        .{ .max_page_rows = 3, .compression = .snappy },
        .{ .max_page_rows = 3, .compression = .lz4_raw, .page_version = .v2 },
        .{ .max_page_rows = 3, .compression = .brotli, .coalesce_pages = true },
    };
    for (options) |case| try std.testing.checkAllAllocationFailures(gpa, roundtrip, .{ case, @as(usize, 1) });
}

fn manyPages(allocator: std.mem.Allocator) !void {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(allocator, &output.writer, &.{.{ .name = "x", .physical_type = .int32 }}, .{ .max_page_rows = 1 });
    defer writer.deinit();
    var batch = try nullableInt32(gpa, &@as([40]i32, @splat(5)), &@as([40]bool, @splat(true)));
    defer batch.deinit(gpa);
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 40 }});
    try writer.finish();
}

test "[failure] - [writer]: an allocation that fails under a page index of many pages is out of memory" {
    try std.testing.checkAllAllocationFailures(gpa, manyPages, .{});
}

test "[unit] - [writer]: keeps one zstd context for every page of a column" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int32 }}, .{ .compression = .zstd, .max_page_rows = 2 });
    defer writer.deinit();
    var batch = try nullableInt32(gpa, &.{ 1, 2, 3, 4, 5, 6, 7, 8 }, &.{ true, true, false, true, true, true, true, true });
    defer batch.deinit(gpa);
    try writer.beginRowGroup(8);
    try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 4 });
    const context = writer.output.encoder.zstd;
    try std.testing.expect(context != null);
    try writer.appendColumn(.{ .batch = &batch, .offset = 4, .len = 4 });
    try std.testing.expectEqual(context, writer.output.encoder.zstd);
    try writer.endColumn();
    try writer.finish();
}

test "[failure] - [writer]: rejects incomplete columns and prevents finalization after sink failure" {
    var small: [10]u8 = undefined;
    var sink = std.Io.Writer.fixed(&small);
    var writer = try zparq.writer.Writer.init(gpa, &sink, &.{.{ .name = "x", .physical_type = .int32 }}, .{});
    defer writer.deinit();
    try writer.beginRowGroup(8);
    try std.testing.expectError(error.RowCountMismatch, writer.endColumn());
    try std.testing.expectError(error.InvalidState, writer.finish());
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    try std.testing.expectError(error.WriteFailed, writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 8 }));
    try std.testing.expectError(error.InvalidState, writer.finish());
}

test "[edge] - [writer]: finalizes an empty schema-valid file" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int32 }}, .{});
    defer writer.deinit();
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 0), reader.metadata.num_rows);
    try std.testing.expectEqual(@as(usize, 0), reader.metadata.key_value_metadata.len);
}

/// Writes one row group of two int32 columns with `compression` and returns the file.
fn twoColumnFile(compression: zparq.Codec) !std.Io.Writer.Allocating {
    var batch = try nullableInt32(gpa, &.{ 1, -2, 3, -4, 5, -6, 7, -8 }, &.{ true, true, false, true, true, true, true, true });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{ .{ .name = "x", .physical_type = .int32 }, .{ .name = "y", .physical_type = .int32 } }, .{ .compression = compression });
    defer writer.deinit();
    try writer.beginRowGroup(8);
    try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 8 });
    try writer.endColumn();
    try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 8 });
    try writer.endColumn();
    try writer.finish();
    return output;
}

test "[unit] - [writer metadata]: chunk and row-group sizes count the uncompressed pages" {
    var plain = try twoColumnFile(.uncompressed);
    defer plain.deinit();
    var snappy = try twoColumnFile(.snappy);
    defer snappy.deinit();
    var plain_reader = try zparq.openBuffer(gpa, plain.written(), .{});
    defer plain_reader.deinit();
    var snappy_reader = try zparq.openBuffer(gpa, snappy.written(), .{});
    defer snappy_reader.deinit();
    const plain_group = plain_reader.metadata.row_groups[0];
    const snappy_group = snappy_reader.metadata.row_groups[0];
    var sum: i64 = 0;
    for (plain_group.columns, snappy_group.columns) |plain_chunk, snappy_chunk| {
        // Without a codec the stored pages are the uncompressed pages.
        try std.testing.expectEqual(plain_chunk.total_compressed_size, plain_chunk.total_uncompressed_size);
        // The same pages compressed keep their uncompressed size.
        try std.testing.expectEqual(plain_chunk.total_uncompressed_size, snappy_chunk.total_uncompressed_size);
        sum += plain_chunk.total_uncompressed_size;
    }
    try std.testing.expectEqual(sum, plain_group.total_byte_size);
    try std.testing.expectEqual(sum, snappy_group.total_byte_size);
}

test "[integration] - [writer]: rejects nulls in required columns without emitting a page" {
    var with_null = try nullableInt32(gpa, &.{ 1, 0, 3, -4, 5, -6, 7, -8 }, &.{ true, false, true, true, true, true, true, true });
    defer with_null.deinit(gpa);
    var batch = try nullableInt32(gpa, &.{ 1, -2, 3, -4, 5, -6, 7, -8 }, &.{ true, true, true, true, true, true, true, true });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int32, .nullable = false }}, .{});
    defer writer.deinit();
    try writer.beginRowGroup(8);
    try std.testing.expectError(error.InvalidBatch, writer.appendColumn(.{ .batch = &with_null, .offset = 0, .len = 8 }));
    try std.testing.expectEqual(@as(usize, 4), output.written().len);
    try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = 8 });
    try writer.endColumn();
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(u16, 0), reader.metadata.columns[0].max_definition_level);
    var decoded = try reader.readColumn(gpa, 0, 0, .{});
    defer decoded.deinit(gpa);
    try support.expectValues(i32, try batch.values(i32), try decoded.values(i32));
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
        var writer = try zparq.writer.Writer.init(gpa, sink, &.{.{ .name = "x", .physical_type = .int32 }}, .{});
        defer writer.deinit();
        try std.testing.expectError(error.WriteFailed, writer.finish());
        try std.testing.expectError(error.InvalidState, writer.finish());
        try std.testing.expectError(error.InvalidState, writer.beginRowGroup(1));
    }
}

test "[failure] - [writer]: rejects invalid UTF-8 before emission and bounds metadata" {
    var invalid = try stringBatch(gpa, &.{ "\xff", "b", "c", "d", "e", "f", "g", "h" });
    defer invalid.deinit(gpa);
    var valid = try stringBatch(gpa, &.{ "a", "b", "c", "d", "e", "f", "g", "h" });
    defer valid.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .utf8 = true }}, .{ .max_row_groups = 1 });
    defer writer.deinit();
    try writer.beginRowGroup(8);
    // Leaves go to a writer that was opened with a nested schema.
    try std.testing.expectError(error.InvalidState, writer.appendLeaf(&valid));
    try std.testing.expectError(error.InvalidBatch, writer.appendColumn(.{ .batch = &invalid, .offset = 0, .len = 8 }));
    try std.testing.expectEqual(@as(usize, 4), output.written().len);
    try writer.appendColumn(.{ .batch = &valid, .offset = 0, .len = 8 });
    try writer.endColumn();
    try std.testing.expectError(error.FooterTooLarge, writer.beginRowGroup(1));
    try writer.finish();

    var bounded = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array }}, .{ .max_footer_bytes = 1 });
    defer bounded.deinit();
    try std.testing.expectError(error.FooterTooLarge, bounded.beginRowGroup(1));
    try std.testing.expectError(error.FooterTooLarge, bounded.finish());
    try std.testing.expectError(error.InvalidState, bounded.finish());
}

test "[integration] - [nested writer]: preserves levels and records across page boundaries" {
    try nestedRoundtrip(gpa, .{ .max_page_rows = 2, .compression = .gzip });
    try nestedRoundtrip(gpa, .{ .max_page_rows = 2, .compression = .zstd, .page_version = .v2 });
    try nestedRoundtrip(gpa, .{ .max_page_rows = 2, .compression = .brotli, .page_version = .v2 });
    try std.testing.checkAllAllocationFailures(gpa, nestedRoundtrip, .{zparq.writer.WriterOptions{ .max_page_rows = 2, .page_version = .v2 }});
}

test "[integration] - [nested writer]: dictionary pages fall back to PLAIN inside a chunk" {
    // A 16-byte bound passes on the first few distinct values, so the later
    // pages of the nested byte-array leaves are PLAIN.
    const options: zparq.writer.WriterOptions = .{ .max_page_rows = 2, .dictionary = .all, .max_dictionary_page_bytes = 16 };
    try nestedRoundtrip(gpa, options);
    try std.testing.checkAllAllocationFailures(gpa, nestedRoundtrip, .{options});
}

test "[failure] - [writer init]: rejects invalid schemas and options before writing the magic" {
    const int32: zparq.writer.Field = .{ .name = "x", .physical_type = .int32 };
    const Case = struct { fields: []const zparq.writer.Field, options: zparq.writer.WriterOptions, expected: anyerror };
    const cases = [_]Case{
        .{ .fields = &.{}, .options = .{}, .expected = error.InvalidSchema },
        .{ .fields = &.{ int32, int32 }, .options = .{}, .expected = error.InvalidSchema },
        .{ .fields = &.{.{ .name = "", .physical_type = .int32 }}, .options = .{}, .expected = error.InvalidSchema },
        .{ .fields = &.{.{ .name = "f", .physical_type = .fixed_len_byte_array }}, .options = .{}, .expected = error.InvalidSchema },
        .{ .fields = &.{.{ .name = "x", .physical_type = .int32, .utf8 = true }}, .options = .{}, .expected = error.InvalidSchema },
        .{ .fields = &.{int32}, .options = .{ .max_page_rows = 0 }, .expected = error.InvalidOptions },
        // A page holds a value of every column: its bytes, and 14 for its levels.
        .{ .fields = &.{int32}, .options = .{ .max_page_bytes = 17 }, .expected = error.InvalidOptions },
        .{ .fields = &.{ int32, .{ .name = "f", .physical_type = .fixed_len_byte_array, .type_length = 40 } }, .options = .{ .max_page_bytes = 53 }, .expected = error.InvalidOptions },
        .{ .fields = &.{int32}, .options = .{ .compression = .lz4, .compression_level = 1 }, .expected = error.InvalidOptions },
        .{ .fields = &.{int32}, .options = .{ .compression = .lzo }, .expected = error.UnsupportedCompression },
        .{ .fields = &.{int32}, .options = .{ .compression = .gzip, .compression_level = 1 }, .expected = error.InvalidOptions },
        .{ .fields = &.{int32}, .options = .{ .compression = .snappy, .compression_level = 1 }, .expected = error.InvalidOptions },
        .{ .fields = &.{int32}, .options = .{ .compression = .zstd, .compression_level = 0 }, .expected = error.InvalidOptions },
        .{ .fields = &.{int32}, .options = .{ .compression = .zstd, .compression_level = 23 }, .expected = error.InvalidOptions },
        .{ .fields = &.{int32}, .options = .{ .compression = .brotli, .compression_level = 12 }, .expected = error.InvalidOptions },
    };
    for (cases) |case| {
        var storage: [8]u8 = undefined;
        var sink = std.Io.Writer.fixed(&storage);
        try std.testing.expectError(case.expected, zparq.writer.Writer.init(gpa, &sink, case.fields, case.options));
        try std.testing.expectEqual(@as(usize, 0), sink.buffered().len);
    }
}

test "[edge] - [writer]: the smallest page limit takes a value of every type, with and without a dictionary" {
    const fields = [_]zparq.writer.Field{ .{ .name = "a", .physical_type = .int64 }, .{ .name = "b", .physical_type = .int32, .nullable = false }, .{ .name = "c", .physical_type = .byte_array } };
    var words: zparq.ColumnChunk = .{ .physical_type = .int64, .max_definition_level = 1, .len = 2, .row_count = 2, .value_count = 2 };
    defer words.deinit(gpa);
    try words.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i64{ 5, -6 }));
    try words.validity_bits.append(gpa, 3);
    var halves: zparq.ColumnChunk = .{ .physical_type = .int32, .len = 2, .row_count = 2, .value_count = 2 };
    defer halves.deinit(gpa);
    try halves.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i32{ 7, 8 }));
    var texts: zparq.ColumnChunk = .{ .physical_type = .byte_array, .max_definition_level = 1, .len = 2, .row_count = 2, .value_count = 2 };
    defer texts.deinit(gpa);
    try texts.offsets.appendSlice(gpa, &.{ 0, 0, 4 });
    try texts.bytes.appendSlice(gpa, "text");
    try texts.validity_bits.append(gpa, 3);
    for ([_]zparq.writer.DictionaryPolicy{ .off, .all }) |dictionary| {
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{ .max_page_bytes = 22, .dictionary = dictionary });
        defer writer.deinit();
        const batches = [_]*zparq.ColumnChunk{ &words, &halves, &texts };
        var views: [3]zparq.ColumnView = undefined;
        for (&views, batches) |*view, batch| view.* = .{ .batch = batch, .offset = 0, .len = 2 };
        try writer.writeBatch(&views);
        try writer.finish();
        var reader = try zparq.openBuffer(gpa, output.written(), .{});
        defer reader.deinit();
        for (batches, 0..) |batch, column| {
            var read = try reader.readColumn(gpa, 0, column, .{});
            defer read.deinit(gpa);
            try support.expectSameBatch(batch, &read);
        }
    }
}

test "[failure] - [writer]: a batch whose buffers do not hold what it counts is refused, and the writer goes on" {
    const schema = [_]zparq.metadata.SchemaNode{ .{ .name = "schema", .num_children = 2 }, .{ .name = "x", .physical_type = .int32, .repetition = .optional }, .{ .name = "s", .physical_type = .byte_array, .repetition = .optional } };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{ .dictionary = .off });
    defer writer.deinit();
    try writer.beginRowGroup(10);
    var number: zparq.ColumnChunk = .{ .physical_type = .int32, .max_definition_level = 1, .len = 10, .row_count = 10, .value_count = 10 };
    defer number.deinit(gpa);
    try number.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&@as([10]i32, @splat(3))));
    try number.validity_bits.appendSlice(gpa, &.{ 0xfe, 0x03 });
    const Change = enum { fewer_slots, short_values, short_validity, more_nulls };
    for (std.enums.values(Change)) |change| {
        var broken = number;
        switch (change) {
            .fewer_slots => broken.value_count = 4,
            .short_values => broken.value_bytes.items.len = 36,
            .short_validity => {
                broken.null_slots = 1;
                broken.validity_bits.items.len = 1;
            },
            .more_nulls => broken.null_slots = 11,
        }
        try std.testing.expectError(error.InvalidBatch, writer.appendLeaf(&broken));
        try std.testing.expectError(error.InvalidBatch, writer.appendColumn(.{ .batch = &broken, .offset = 0, .len = 10 }));
    }
    try writer.appendLeaf(&number);
    try writer.endColumn();
    var text: zparq.ColumnChunk = .{ .physical_type = .byte_array, .max_definition_level = 1, .len = 10, .row_count = 10, .value_count = 10 };
    defer text.deinit(gpa);
    try text.bytes.appendSlice(gpa, "0123456789");
    for (0..11) |end| try text.offsets.append(gpa, @intCast(end));
    for ([_]bool{ false, true }) |past_data| {
        var broken = text;
        if (past_data) broken.bytes.items.len = 9 else broken.offsets.items.len = 10;
        try std.testing.expectError(error.InvalidBatch, writer.appendLeaf(&broken));
        try std.testing.expectError(error.InvalidBatch, writer.appendColumn(.{ .batch = &broken, .offset = 0, .len = 10 }));
    }
    try writer.appendColumn(.{ .batch = &text, .offset = 0, .len = 10 });
    try writer.endColumn();
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 10), reader.metadata.num_rows);
}

test "[integration] - [writer]: a dictionary view is written as its values" {
    var source = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer source.deinit();
    const field: zparq.writer.Field = .{ .name = "s", .physical_type = .byte_array };
    for ([_]zparq.writer.DictionaryPolicy{ .off, .all }) |dictionary| {
        var files: [3]std.Io.Writer.Allocating = undefined;
        for (&files, 0..) |*file, way| {
            file.* = .init(gpa);
            errdefer for (files[0 .. way + 1]) |*made| made.deinit();
            // The plain views of the column, its dictionary views, and those through the buffered writer.
            var stream = try zparq.RecordBatchReader.init(gpa, &source, .{ .fields = &.{0}, .dictionary_fields = if (way == 0) &.{} else &.{0}, .max_rows = 7 });
            defer stream.deinit();
            const options: zparq.writer.WriterOptions = .{ .dictionary = dictionary, .max_page_rows = 5 };
            if (way == 2) {
                var writer = try zparq.writer.BufferedWriter.init(gpa, &file.writer, &.{field}, .{ .writer = options });
                defer writer.deinit();
                while (try stream.next()) |batch| {
                    try writer.writeBatch(batch.columns);
                    try writer.flush();
                }
                try writer.finish();
                continue;
            }
            var writer = try zparq.writer.Writer.init(gpa, &file.writer, &.{field}, options);
            defer writer.deinit();
            while (try stream.next()) |batch| {
                try std.testing.expectEqual(way == 1, batch.columns[0].batch.dictionary);
                try writer.writeBatch(batch.columns);
            }
            try writer.finish();
        }
        defer for (&files) |*file| file.deinit();
        for (files[1..]) |*file| try std.testing.expectEqualSlices(u8, files[0].written(), file.written());
    }
}

test "[edge] - [writer]: writeBatch adds no row group for empty views" {
    var source = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    const fields = [_]zparq.writer.Field{ .{ .name = "a", .physical_type = .int32 }, .{ .name = "b", .physical_type = .int32 } };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{});
    defer writer.deinit();
    const empty: zparq.ColumnView = .{ .batch = &batch, .offset = 0, .len = 0 };
    try writer.writeBatch(&.{ empty, empty });
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 0), reader.metadata.row_groups.len);
    try std.testing.expectEqual(@as(i64, 0), reader.metadata.num_rows);
}

test "[failure] - [writer]: writeBatch rejects column-count and length mismatches" {
    var source = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    const fields = [_]zparq.writer.Field{ .{ .name = "a", .physical_type = .int32 }, .{ .name = "b", .physical_type = .int32 } };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{});
    defer writer.deinit();
    const full: zparq.ColumnView = .{ .batch = &batch, .offset = 0, .len = 8 };
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(&.{full}));
    try std.testing.expectError(error.RowCountMismatch, writer.writeBatch(&.{ full, .{ .batch = &batch, .offset = 0, .len = 7 } }));

    // The rejected calls emitted nothing, so the writer still accepts a group.
    try writer.writeBatch(&.{ full, full });
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 1), reader.metadata.row_groups.len);
    var decoded = try reader.readColumn(gpa, 0, 1, .{});
    defer decoded.deinit(gpa);
    try support.expectValues(i32, &.{ 1, -2, 3, -4, 5, -6, 7, -8 }, try decoded.values(i32));
}

test "[failure] - [writer]: rejects a zero-row group and nested leaves before emission" {
    var nested = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer nested.deinit();
    var repeated = try nested.readColumn(gpa, 0, 0, .{});
    defer repeated.deinit(gpa);
    var flat = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer flat.deinit();
    var ints = try flat.readColumn(gpa, 0, 1, .{});
    defer ints.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const fields = [_]zparq.writer.Field{.{ .name = "x", .physical_type = .int32 }};
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{});
    defer writer.deinit();
    try std.testing.expectError(error.RowCountMismatch, writer.beginRowGroup(0));
    try writer.beginRowGroup(8);
    try std.testing.expectError(error.UnsupportedNesting, writer.appendColumn(.{ .batch = &repeated, .offset = 0, .len = 4 }));
    try writer.appendColumn(.{ .batch = &ints, .offset = 0, .len = 8 });
    try writer.endColumn();
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 8), reader.metadata.num_rows);
}

test "[failure] - [buffered writer]: rejects zero group limits, nested and dense input" {
    var nested = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer nested.deinit();
    var repeated = try nested.readColumn(gpa, 0, 0, .{});
    defer repeated.deinit(gpa);
    var flat = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer flat.deinit();
    var dense = try flat.readColumn(gpa, 0, 1, .{ .layout = .dense });
    defer dense.deinit(gpa);
    const fields = [_]zparq.writer.Field{.{ .name = "x", .physical_type = .int32 }};
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try std.testing.expectError(error.InvalidOptions, zparq.writer.BufferedWriter.init(gpa, &output.writer, &fields, .{ .max_group_rows = 0 }));
    try std.testing.expectError(error.InvalidOptions, zparq.writer.BufferedWriter.init(gpa, &output.writer, &fields, .{ .max_group_bytes = 0 }));
    // A group may be larger than 4 GiB, as it may for `RecordWriter`.
    var writer = try zparq.writer.BufferedWriter.init(gpa, &output.writer, &fields, .{ .max_group_rows = 1 << 33, .max_group_bytes = 1 << 33 });
    defer writer.deinit();
    try std.testing.expectError(error.UnsupportedNesting, writer.writeBatch(&.{.{ .batch = &repeated, .offset = 0, .len = 4 }}));
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(&.{.{ .batch = &dense, .offset = 0, .len = 8 }}));
    try std.testing.expectEqual(@as(u64, 0), writer.group.rows);
}

test "[unit] - [writer]: writes the PLAIN V1 bytes of three int32 values without a codec and statistics" {
    // Statistics and the page index are off, so this pins the page and footer layout alone.
    // Each segment follows the Parquet thrift layout: the magic, a page header
    // (type, sizes, CRC32 of the payload, data page header), the payload (a
    // 4-byte length 2, then one bit-packed group: header (1 << 1) | 1 = 0x03 and
    // the level bits 1, 1, 1 with five zero pad bits = 0x07, then the values), the
    // FileMetaData footer (one optional INT32 column `x`, 3 rows, then field 6,
    // created_by, as a length byte and "zparq version X.Y.Z", and the stop byte),
    // the footer length, and the magic.
    const header = [_]u8{
        0x05, 0x02, 0x00, 0x05, 0x04, 0x24, 0x05, 0x06, 0x24, 0x05, 0x08, 0x9d, 0xf1,
        0xbc, 0xf1, 0x0a, 0x0c, 0x0a, 0x05, 0x02, 0x06, 0x05, 0x04, 0x00, 0x05, 0x06,
        0x06, 0x05, 0x08, 0x06, 0x00, 0x00,
    };
    const payload = [_]u8{
        0x02, 0x00, 0x00, 0x00, 0x03, 0x07, 0x01, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00,
        0x00, 0x03, 0x00, 0x00, 0x00,
    };
    const footer_head = [_]u8{
        0x05, 0x02, 0x02, 0x09, 0x04, 0x2c, 0x08, 0x08, 0x06, 0x73, 0x63, 0x68, 0x65,
        0x6d, 0x61, 0x05, 0x0a, 0x02, 0x00, 0x05, 0x02, 0x02, 0x05, 0x06, 0x02, 0x08,
        0x08, 0x01, 0x78, 0x00, 0x06, 0x06, 0x06, 0x09, 0x08, 0x1c, 0x09, 0x02, 0x1c,
        0x06, 0x04, 0x08, 0x0c, 0x06, 0x05, 0x02, 0x02, 0x09, 0x04, 0x25, 0x00, 0x06,
        0x09, 0x06, 0x18, 0x01, 0x78, 0x05, 0x08, 0x00, 0x06, 0x0a, 0x06, 0x06, 0x0c,
        0x64, 0x06, 0x0e, 0x64, 0x06, 0x12, 0x08, 0x00, 0x00, 0x06, 0x04, 0x64, 0x06,
        0x06, 0x06, 0x00, 0x08, 0x0c,
    };
    const stamp = "zparq version " ++ zparq.version;
    comptime std.debug.assert(stamp.len < 0x80);
    const footer = footer_head ++ [_]u8{stamp.len} ++ stamp.* ++ [_]u8{0x00};
    const expected = "PAR1".* ++ header ++ payload ++ footer ++ std.mem.toBytes(std.mem.nativeToLittle(u32, footer.len)) ++ "PAR1".*;

    var source = try zparq.openBuffer(gpa, support.fixtures.plain_crc, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    const fields = [_]zparq.writer.Field{.{ .name = "x", .physical_type = .int32 }};
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{ .compression = .uncompressed, .statistics = false, .page_index = false });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 3 }});
    try writer.finish();
    try std.testing.expectEqualSlices(u8, &expected, output.written());

    var reader = try zparq.openBuffer(gpa, &expected, .{});
    defer reader.deinit();
    var decoded = try reader.readColumn(gpa, 0, 0, .{});
    defer decoded.deinit(gpa);
    try support.expectValues(i32, &.{ 1, 2, 3 }, try decoded.values(i32));
}

/// A spaced INT32 batch; `valid[i]` false makes row i null, and its value must be 0.
fn nullableInt32(allocator: std.mem.Allocator, values: []const i32, valid: []const bool) !zparq.ColumnChunk {
    var batch: zparq.ColumnChunk = .{ .physical_type = .int32, .max_definition_level = 1, .len = values.len, .value_count = values.len, .row_count = values.len };
    errdefer batch.deinit(allocator);
    try batch.validity_bits.appendNTimes(allocator, 0, (values.len + 7) / 8);
    var nulls: usize = 0;
    for (valid, 0..) |present, i| {
        if (present) batch.validity_bits.items[i / 8] |= @as(u8, 1) << @intCast(i % 8) else nulls += 1;
    }
    batch.null_slots = nulls;
    batch.null_entries = nulls;
    try batch.value_bytes.appendSlice(allocator, std.mem.sliceAsBytes(values));
    return batch;
}

/// A required batch of one fixed-width physical type.
fn requiredBatch(allocator: std.mem.Allocator, physical: zparq.PhysicalType, values: anytype) !zparq.ColumnChunk {
    var batch: zparq.ColumnChunk = .{ .physical_type = physical, .len = values.len, .value_count = values.len, .row_count = values.len };
    errdefer batch.deinit(allocator);
    try batch.value_bytes.appendSlice(allocator, std.mem.sliceAsBytes(values));
    return batch;
}

/// A required BYTE_ARRAY batch; each string is one value.
fn stringBatch(allocator: std.mem.Allocator, strings: []const []const u8) !zparq.ColumnChunk {
    var batch: zparq.ColumnChunk = .{ .physical_type = .byte_array, .len = strings.len, .value_count = strings.len, .row_count = strings.len };
    errdefer batch.deinit(allocator);
    try batch.offsets.append(allocator, 0);
    for (strings) |value| {
        try batch.bytes.appendSlice(allocator, value);
        try batch.offsets.append(allocator, @intCast(batch.bytes.items.len));
    }
    return batch;
}

test "[unit] - [writer statistics]: int32 chunk bounds and null counts span pages" {
    var batch = try nullableInt32(gpa, &.{ 5, 0, -3, 7, 0, 0 }, &.{ true, false, true, true, false, false });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int32 }}, .{ .max_page_rows = 2 });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 6 }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    const stats = chunk.statistics.?;
    try std.testing.expectEqual(@as(i64, 3), stats.null_count.?);
    try std.testing.expectEqualSlices(u8, &.{ 0xfd, 0xff, 0xff, 0xff }, stats.min_value.?);
    try std.testing.expectEqualSlices(u8, &.{ 7, 0, 0, 0 }, stats.max_value.?);
    try std.testing.expect(stats.is_min_value_exact.? and stats.is_max_value_exact.?);
    try std.testing.expect(chunk.column_index != null and chunk.offset_index != null);
}

test "[unit] - [writer statistics]: unsigned annotations compare as unsigned" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "u", .physical_type = .int32, .repetition = .required, .converted_type = .uint_32, .logical_type = .{ .integer = .{ .bit_width = 32, .signed = false } } },
    };
    var batch = try requiredBatch(gpa, .int32, @as([]const i32, &.{ 1, -1 }));
    defer batch.deinit(gpa);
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
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    try std.testing.expectEqualSlices(u8, &.{ 1, 0, 0, 0 }, stats.min_value.?);
    try std.testing.expectEqualSlices(u8, &.{ 0xff, 0xff, 0xff, 0xff }, stats.max_value.?);
}

test "[unit] - [writer statistics]: decimal bounds compare as signed big-endian" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "d", .physical_type = .byte_array, .repetition = .required, .converted_type = .decimal, .scale = 2, .precision = 9, .logical_type = .{ .decimal = .{ .scale = 2, .precision = 9 } } },
    };
    var batch = try stringBatch(gpa, &.{ "\x00\x05", "\xff\xfb", "\x01\x00" });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(3);
    try writer.appendLeaf(&batch);
    try writer.endColumn();
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    try std.testing.expectEqualStrings("\xff\xfb", stats.min_value.?);
    try std.testing.expectEqualStrings("\x01\x00", stats.max_value.?);
}

test "[edge] - [writer statistics]: a boolean column without a defined order writes no bounds" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "b", .physical_type = .boolean, .repetition = .required, .logical_type = .unknown },
    };
    var batch: zparq.ColumnChunk = .{ .physical_type = .boolean, .len = 2, .value_count = 2, .row_count = 2 };
    defer batch.deinit(gpa);
    try batch.value_bytes.append(gpa, 0b01);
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
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    try std.testing.expect(stats.min_value == null and stats.max_value == null);
}

test "[unit] - [writer statistics]: float16 bounds follow the IEEE total order and read back the same bits" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "h", .physical_type = .fixed_len_byte_array, .type_length = 2, .repetition = .required, .logical_type = .float16 },
    };
    // -0.0, NaN, the largest finite value, the smallest subnormal, and 1.0.
    const halves = [_]u16{ 0x8000, 0x7e00, 0x7bff, 0x0001, 0x3c00 };
    var batch: zparq.ColumnChunk = .{ .physical_type = .fixed_len_byte_array, .type_length = 2, .len = halves.len, .value_count = halves.len, .row_count = halves.len };
    defer batch.deinit(gpa);
    try batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&halves));
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(halves.len);
    try writer.appendLeaf(&batch);
    try writer.endColumn();
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(zparq.metadata.ColumnOrder.ieee_754_total, reader.metadata.column_orders[0]);
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    try std.testing.expectEqual(@as(i64, 1), stats.nan_count.?);
    // The minimum is -0.0, the maximum the largest finite value; the NaN is not a bound.
    try std.testing.expectEqualSlices(u8, &.{ 0x00, 0x80 }, stats.min_value.?);
    try std.testing.expectEqualSlices(u8, &.{ 0xff, 0x7b }, stats.max_value.?);
    var record = try zparq.readRowGroup(gpa, &reader, 0);
    defer record.deinit();
    const bytes = std.mem.sliceAsBytes(&halves);
    const values: [*]const u8 = @ptrCast(record.array.children.?[0].buffers.?[1].?);
    try std.testing.expectEqualSlices(u8, bytes, values[0..bytes.len]);
}

test "[failure] - [writer]: a float16 or uuid annotation on the wrong physical type is refused" {
    const float16 = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "h", .physical_type = .fixed_len_byte_array, .type_length = 4, .repetition = .required, .logical_type = .float16 },
    };
    const uuid = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "u", .physical_type = .byte_array, .repetition = .required, .logical_type = .uuid },
    };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try std.testing.expectError(error.InvalidSchema, zparq.writer.Writer.initSchema(gpa, &output.writer, &float16, .{}));
    try std.testing.expectError(error.InvalidSchema, zparq.writer.Writer.initSchema(gpa, &output.writer, &uuid, .{}));
}

test "[unit] - [writer]: initSchema writes the converted type of each logical annotation" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 3 },
        .{ .name = "day", .physical_type = .int32, .repetition = .required, .logical_type = .date },
        .{ .name = "u", .physical_type = .int32, .repetition = .required, .logical_type = .{ .integer = .{ .bit_width = 32, .signed = false } } },
        .{ .name = "d", .physical_type = .int32, .repetition = .required, .logical_type = .{ .decimal = .{ .scale = 2, .precision = 9 } } },
    };
    var day = try requiredBatch(gpa, .int32, @as([]const i32, &.{1}));
    defer day.deinit(gpa);
    var unsigned = try requiredBatch(gpa, .int32, @as([]const i32, &.{2}));
    defer unsigned.deinit(gpa);
    var decimal = try requiredBatch(gpa, .int32, @as([]const i32, &.{314}));
    defer decimal.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(1);
    try writer.appendLeaf(&day);
    try writer.endColumn();
    try writer.appendLeaf(&unsigned);
    try writer.endColumn();
    try writer.appendLeaf(&decimal);
    try writer.endColumn();
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const written = reader.metadata.schema;
    try std.testing.expectEqual(@as(?zparq.ConvertedType, .date), written[1].converted_type);
    try std.testing.expectEqual(@as(?zparq.ConvertedType, .uint_32), written[2].converted_type);
    try std.testing.expectEqual(@as(?zparq.ConvertedType, .decimal), written[3].converted_type);
    try std.testing.expectEqual(@as(?i32, 2), written[3].scale);
    try std.testing.expectEqual(@as(?i32, 9), written[3].precision);
}

test "[integration] - [writer]: JSON, ENUM, and BSON columns keep their annotations and values" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 3 },
        .{ .name = "doc", .physical_type = .byte_array, .repetition = .required, .logical_type = .json },
        .{ .name = "kind", .physical_type = .byte_array, .repetition = .required, .logical_type = .@"enum" },
        .{ .name = "blob", .physical_type = .byte_array, .repetition = .required, .logical_type = .bson },
    };
    const docs = [_][]const u8{ "{}", "[1, \"x\"]" };
    const kinds = [_][]const u8{ "red", "" };
    const blobs = [_][]const u8{ "\x05\x00\x00\x00\x00", "\xff\x00" };
    var doc = try stringBatch(gpa, &docs);
    defer doc.deinit(gpa);
    var kind = try stringBatch(gpa, &kinds);
    defer kind.deinit(gpa);
    var blob = try stringBatch(gpa, &blobs);
    defer blob.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(2);
    for ([_]*const zparq.ColumnChunk{ &doc, &kind, &blob }) |batch| {
        try writer.appendLeaf(batch);
        try writer.endColumn();
    }
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const written = reader.metadata.schema;
    try std.testing.expectEqual(@as(?zparq.ConvertedType, .json), written[1].converted_type);
    try std.testing.expectEqual(@as(?zparq.ConvertedType, .@"enum"), written[2].converted_type);
    try std.testing.expectEqual(@as(?zparq.ConvertedType, .bson), written[3].converted_type);
    try std.testing.expect(std.meta.activeTag(written[1].logical_type.?) == .json);
    try std.testing.expect(std.meta.activeTag(written[2].logical_type.?) == .@"enum");
    try std.testing.expect(std.meta.activeTag(written[3].logical_type.?) == .bson);
    for (0..3) |column| {
        var actual = try reader.readColumn(gpa, 0, column, .{});
        defer actual.deinit(gpa);
        try expectStrings(&actual, switch (column) {
            0 => &docs,
            1 => &kinds,
            else => &blobs,
        });
    }
}

test "[failure] - [writer]: STRING, JSON, and ENUM values that are not UTF-8 are refused" {
    var bad = try stringBatch(gpa, &.{ "good", "\xff" });
    defer bad.deinit(gpa);
    for ([_]zparq.LogicalType{ .string, .json, .@"enum" }) |annotation| {
        const schema = [_]zparq.metadata.SchemaNode{
            .{ .name = "schema", .num_children = 1 },
            .{ .name = "text", .physical_type = .byte_array, .repetition = .required, .logical_type = annotation },
        };
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{});
        defer writer.deinit();
        try writer.beginRowGroup(2);
        try std.testing.expectError(error.InvalidBatch, writer.appendLeaf(&bad));
        try std.testing.expectError(error.InvalidBatch, writer.appendColumn(.{ .batch = &bad, .offset = 0, .len = 2 }));
        // The rows before the bad one can still be written.
        try writer.appendColumn(.{ .batch = &bad, .offset = 0, .len = 1 });
    }
}

test "[failure] - [writer]: JSON, ENUM, and BSON annotations on another physical type are refused" {
    for ([_]zparq.LogicalType{ .json, .@"enum", .bson }) |annotation| {
        const schema = [_]zparq.metadata.SchemaNode{
            .{ .name = "schema", .num_children = 1 },
            .{ .name = "value", .physical_type = .int32, .repetition = .required, .logical_type = annotation },
        };
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        try std.testing.expectError(error.InvalidSchema, zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{}));
    }
}

test "[integration] - [writer]: a UUID column reads back as 16-byte values" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "id", .physical_type = .fixed_len_byte_array, .type_length = 16, .repetition = .required, .logical_type = .uuid },
    };
    const uuids = [_]u8{
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
        0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01,
    };
    var batch: zparq.ColumnChunk = .{ .physical_type = .fixed_len_byte_array, .type_length = 16, .len = 2, .value_count = 2, .row_count = 2 };
    defer batch.deinit(gpa);
    try batch.value_bytes.appendSlice(gpa, &uuids);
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
    var record = try zparq.readRowGroup(gpa, &reader, 0);
    defer record.deinit();
    try std.testing.expectEqualStrings("w:16", std.mem.span(record.schema.children.?[0].format.?));
    const values: [*]const u8 = @ptrCast(record.array.children.?[0].buffers.?[1].?);
    try std.testing.expectEqualSlices(u8, &uuids, values[0..uuids.len]);
}

test "[integration] - [writer]: an UNKNOWN column reads back as an Arrow null array" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "n", .physical_type = .int32, .repetition = .optional, .logical_type = .unknown },
    };
    var batch = try nullableInt32(gpa, &.{ 0, 0 }, &.{ false, false });
    defer batch.deinit(gpa);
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
    var record = try zparq.readRowGroup(gpa, &reader, 0);
    defer record.deinit();
    const column = record.array.children.?[0];
    try std.testing.expectEqualStrings("n", std.mem.span(record.schema.children.?[0].format.?));
    try std.testing.expectEqual(@as(i64, 2), column.length);
    try std.testing.expectEqual(@as(i64, 2), column.null_count);
    try std.testing.expectEqual(@as(i64, 0), column.n_buffers);
}

test "[failure] - [writer]: an UNKNOWN column that holds a value is refused on read" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "n", .physical_type = .int32, .repetition = .optional, .logical_type = .unknown },
    };
    var batch = try nullableInt32(gpa, &.{ 0, 5 }, &.{ false, true });
    defer batch.deinit(gpa);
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
    try std.testing.expectError(error.InvalidMetadata, zparq.readRowGroup(gpa, &reader, 0));
}

/// Writes one required DOUBLE column and checks its bounds bit for bit.
/// Null bounds are checked as absent. A NaN count is always written, and the
/// column order is IEEE 754 total order.
fn expectDoubleBounds(values: []const f64, min: ?f64, max: ?f64, nans: i64) !void {
    var batch = try requiredBatch(gpa, .double, values);
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "d", .physical_type = .double, .nullable = false }}, .{});
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = values.len }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(zparq.metadata.ColumnOrder.ieee_754_total, reader.metadata.column_orders[0]);
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    try std.testing.expectEqual(nans, stats.nan_count.?);
    if (min) |expected| {
        try std.testing.expectEqual(@as(u64, @bitCast(expected)), std.mem.readInt(u64, stats.min_value.?[0..8], .little));
    } else {
        try std.testing.expect(stats.min_value == null);
    }
    if (max) |expected| {
        try std.testing.expectEqual(@as(u64, @bitCast(expected)), std.mem.readInt(u64, stats.max_value.?[0..8], .little));
    } else {
        try std.testing.expect(stats.max_value == null);
    }
}

test "[unit] - [writer statistics]: float bounds follow the IEEE total order and count NaN apart" {
    const nan = std.math.nan(f64);
    // NaN is left out of the bounds, and -0.0 sorts below +0.0.
    try expectDoubleBounds(&.{ nan, -0.0, 2.5 }, -0.0, 2.5, 1);
    try expectDoubleBounds(&.{ 0.0, -0.0 }, -0.0, 0.0, 0);
    try expectDoubleBounds(&.{ std.math.inf(f64), -0.0, 0.0, -std.math.inf(f64), nan }, -std.math.inf(f64), std.math.inf(f64), 1);
}

test "[edge] - [writer statistics]: a double chunk of only NaN has its smallest and largest NaN as bounds" {
    const nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0000));
    const negative_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0000));
    // -NaN sorts below every number and +NaN above every number.
    try expectDoubleBounds(&.{ nan, negative_nan, nan }, negative_nan, nan, 3);
    try expectDoubleBounds(&.{nan}, nan, nan, 1);
}

test "[unit] - [writer statistics]: FLOAT chunks carry IEEE total order bounds and a NaN count" {
    const values = [_]f32{ std.math.nan(f32), -0.0, 0.0, 2.5 };
    var batch = try requiredBatch(gpa, .float, &values);
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "f", .physical_type = .float, .nullable = false }}, .{});
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = values.len }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(zparq.metadata.ColumnOrder.ieee_754_total, reader.metadata.column_orders[0]);
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    try std.testing.expectEqual(@as(i64, 1), stats.nan_count.?);
    try std.testing.expectEqualSlices(u8, &.{ 0x00, 0x00, 0x00, 0x80 }, stats.min_value.?);
    try std.testing.expectEqualSlices(u8, &.{ 0x00, 0x00, 0x20, 0x40 }, stats.max_value.?);
}

test "[unit] - [writer statistics]: an all-NaN chunk keeps a column index whose bounds are NaN" {
    const nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0000));
    var batch = try requiredBatch(gpa, .double, &[_]f64{ nan, nan });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "d", .physical_type = .double, .nullable = false }}, .{});
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 2 }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    try std.testing.expect(chunk.column_index != null);
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(gpa);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const index = try zparq.metadata.parseColumnIndex(arena.allocator(), try reader.indexBytes(&buffer, chunk.column_index.?));
    try std.testing.expectEqual(false, index.null_pages[0]);
    try std.testing.expectEqual(@as(u64, @bitCast(nan)), std.mem.readInt(u64, index.min_values[0][0..8], .little));
    try std.testing.expectEqual(@as(u64, @bitCast(nan)), std.mem.readInt(u64, index.max_values[0][0..8], .little));
}

test "[unit] - [writer statistics]: each leaf's column order follows its type" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 3 },
        .{ .name = "i", .physical_type = .int32, .repetition = .required },
        .{ .name = "d", .physical_type = .double, .repetition = .required },
        .{ .name = "h", .physical_type = .fixed_len_byte_array, .type_length = 2, .repetition = .required, .logical_type = .float16 },
    };
    var ints = try requiredBatch(gpa, .int32, &[_]i32{1});
    defer ints.deinit(gpa);
    var doubles = try requiredBatch(gpa, .double, &[_]f64{2.0});
    defer doubles.deinit(gpa);
    const halves = [_]u16{0x3c00};
    var half = try requiredBatch(gpa, .fixed_len_byte_array, &halves);
    half.type_length = 2;
    defer half.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(1);
    try writer.appendLeaf(&ints);
    try writer.endColumn();
    try writer.appendLeaf(&doubles);
    try writer.endColumn();
    try writer.appendLeaf(&half);
    try writer.endColumn();
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqualSlices(zparq.metadata.ColumnOrder, &.{ .type_defined, .ieee_754_total, .ieee_754_total }, reader.metadata.column_orders);
}

test "[unit] - [writer statistics]: byte-array bounds compare unsigned and byte-wise" {
    var batch = try stringBatch(gpa, &.{ "apple", "zz", "Zebra", "\xc3\xa9" });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false }}, .{});
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 4 }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    try std.testing.expectEqualStrings("Zebra", stats.min_value.?);
    try std.testing.expectEqualStrings("\xc3\xa9", stats.max_value.?);
    try std.testing.expect(stats.is_min_value_exact.? and stats.is_max_value_exact.?);
}

test "[edge] - [writer statistics]: truncated bounds stay valid and are marked inexact" {
    var batch = try stringBatch(gpa, &.{ "apple", "cherry" });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false }}, .{ .truncate_bounds = 4 });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 2 }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    // The minimum keeps a prefix. The maximum keeps "cher" and raises its last byte: "ches".
    try std.testing.expectEqualStrings("appl", stats.min_value.?);
    try std.testing.expectEqualStrings("ches", stats.max_value.?);
    try std.testing.expect(!stats.is_min_value_exact.? and !stats.is_max_value_exact.?);
}

test "[edge] - [writer statistics]: truncated bounds are values of their column" {
    // A bound of text ends between characters, and one of a type of fixed length is not cut.
    var text = try stringBatch(gpa, &.{ "a\u{e9}t\u{e9}", "\u{17c}\u{f3}\u{142}w" });
    defer text.deinit(gpa);
    var keys: zparq.ColumnChunk = .{ .physical_type = .fixed_len_byte_array, .type_length = 4, .len = 2, .value_count = 2, .row_count = 2 };
    defer keys.deinit(gpa);
    try keys.value_bytes.appendSlice(gpa, "\x00\x01\x02\x03\xfe\xff\xff\xff");
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const fields = [_]zparq.writer.Field{ .{ .name = "s", .physical_type = .byte_array, .nullable = false, .utf8 = true }, .{ .name = "k", .physical_type = .fixed_len_byte_array, .type_length = 4, .nullable = false } };
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{ .truncate_bounds = 3 });
    defer writer.deinit();
    try writer.writeBatch(&.{ .{ .batch = &text, .offset = 0, .len = 2 }, .{ .batch = &keys, .offset = 0, .len = 2 } });
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const columns = reader.metadata.row_groups[0].columns;
    const words = columns[0].statistics.?;
    try std.testing.expectEqualStrings("a\u{e9}", words.min_value.?);
    try std.testing.expectEqualStrings("\u{17d}", words.max_value.?);
    try std.testing.expect(!words.is_min_value_exact.? and !words.is_max_value_exact.?);
    const whole = columns[1].statistics.?;
    try std.testing.expectEqualStrings("\x00\x01\x02\x03", whole.min_value.?);
    try std.testing.expectEqualStrings("\xfe\xff\xff\xff", whole.max_value.?);
    try std.testing.expect(whole.is_min_value_exact.? and whole.is_max_value_exact.?);
}

test "[edge] - [writer statistics]: decimal bounds are never truncated" {
    // The maximum 65536 is 00 01 00 00. A two-byte prefix reads as 2, which is not
    // a bound on the column, so the bounds must stay whole.
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "d", .physical_type = .byte_array, .repetition = .required, .converted_type = .decimal, .scale = 0, .precision = 9, .logical_type = .{ .decimal = .{ .scale = 0, .precision = 9 } } },
    };
    var batch = try stringBatch(gpa, &.{ "\x00\x00\x00\x01", "\x00\x01\x00\x00" });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{ .truncate_bounds = 2 });
    defer writer.deinit();
    try writer.beginRowGroup(2);
    try writer.appendLeaf(&batch);
    try writer.endColumn();
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    try std.testing.expectEqualSlices(u8, "\x00\x00\x00\x01", stats.min_value.?);
    try std.testing.expectEqualSlices(u8, "\x00\x01\x00\x00", stats.max_value.?);
    try std.testing.expect(stats.is_min_value_exact.? and stats.is_max_value_exact.?);
}

test "[edge] - [writer statistics]: bounds over max_bound_bytes are omitted with the column index" {
    var batch = try stringBatch(gpa, &.{ "apple", "cherry" });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false }}, .{ .max_bound_bytes = 4 });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 2 }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    try std.testing.expect(chunk.statistics.?.min_value == null and chunk.statistics.?.max_value == null);
    try std.testing.expect(chunk.column_index == null and chunk.offset_index != null);
}

test "[edge] - [writer statistics]: an all-null chunk writes its null count and no bounds" {
    var batch = try nullableInt32(gpa, &.{ 0, 0, 0 }, &.{ false, false, false });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int32 }}, .{});
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 3 }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    try std.testing.expectEqual(@as(i64, 3), chunk.statistics.?.null_count.?);
    try std.testing.expect(chunk.statistics.?.min_value == null and chunk.statistics.?.max_value == null);
    try std.testing.expect(chunk.column_index != null);
}

test "[unit] - [writer statistics]: statistics and page index are off on request" {
    var batch = try nullableInt32(gpa, &.{ 1, 2 }, &.{ true, true });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int32 }}, .{ .statistics = false, .page_index = false });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 2 }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    try std.testing.expect(chunk.statistics == null and chunk.column_index == null and chunk.offset_index == null);
    try std.testing.expectEqual(@as(usize, 0), reader.metadata.column_orders.len);
}

test "[unit] - [writer statistics]: nested leaves have bounds and a page index" {
    var source = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer source.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, source.metadata.schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(4);
    for (0..source.metadata.columns.len) |column| {
        var batch = try source.readColumn(gpa, 0, column, .{});
        defer batch.deinit(gpa);
        try writer.appendLeaf(&batch);
        try writer.endColumn();
    }
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    for (reader.metadata.row_groups[0].columns) |chunk| {
        try std.testing.expect(chunk.statistics != null and chunk.column_index != null and chunk.offset_index != null);
    }
}

test "[failure] - [writer]: levels that add to a list no element started are refused" {
    var source = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer source.deinit();
    // [[1, 2], null, [], [3, null, 4]]: the empty list's entry becomes a second
    // element of the null list before it.
    var batch = try source.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    batch.rep_levels.items[3] = 1;
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, source.metadata.schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(4);
    try std.testing.expectError(error.InvalidBatch, writer.appendLeaf(&batch));
}

test "[unit] - [writer statistics]: INT96 chunks carry null counts and no column orders" {
    var source = try zparq.openBuffer(gpa, support.fixtures.int96, .{});
    defer source.deinit();
    var batch = try source.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "t", .physical_type = .int96 }}, .{});
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = batch.len }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const stats = reader.metadata.row_groups[0].columns[0].statistics.?;
    try std.testing.expectEqual(@as(i64, @intCast(batch.null_entries)), stats.null_count.?);
    try std.testing.expect(stats.min_value == null and stats.max_value == null);
    try std.testing.expectEqual(@as(usize, 0), reader.metadata.column_orders.len);
}

/// Checks that each row of a required byte-array batch holds the expected string.
fn expectStrings(batch: *const zparq.ColumnChunk, expected: []const []const u8) !void {
    try std.testing.expectEqual(expected.len, batch.len);
    for (expected, 0..) |text, i| {
        try std.testing.expect(!batch.isNull(i));
        try std.testing.expectEqualStrings(text, batch.byteArray(i));
    }
}

/// Twenty distinct strings of two bytes: each dictionary entry takes six bytes.
const distinct_strings = blk: {
    var names: [20][]const u8 = undefined;
    for (&names, 0..) |*name, i| name.* = std.fmt.comptimePrint("v{d}", .{i});
    break :blk names;
};

/// Writes `strings` as one required UTF-8 column and reads it back, checking
/// every value. `allocator` serves the writer; the reader uses `gpa`.
fn dictionaryRoundtrip(allocator: std.mem.Allocator, strings: []const []const u8, options: zparq.writer.WriterOptions) !void {
    var batch = try stringBatch(gpa, strings);
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(allocator, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false, .utf8 = true }}, options);
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = strings.len }});
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    var actual = try reader.readColumn(gpa, 0, 0, .{});
    defer actual.deinit(gpa);
    try expectStrings(&actual, strings);
}

fn fallbackRoundtrip(allocator: std.mem.Allocator) !void {
    try dictionaryRoundtrip(allocator, &distinct_strings, .{ .dictionary = .byte_arrays, .max_page_rows = 4, .max_dictionary_page_bytes = 32 });
}

test "[integration] - [writer dictionary]: byte arrays round-trip with index runs across pages" {
    const strings = [_][]const u8{ "alpha", "beta", "alpha", "alpha", "", "beta", "alpha", "gamma", "beta", "alpha" };
    var batch = try stringBatch(gpa, &strings);
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false, .utf8 = true }}, .{ .max_page_rows = 3 });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = strings.len }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    try std.testing.expect(chunk.encodings.has(.rle_dictionary));
    try std.testing.expect(chunk.dictionary_page_offset != null);
    var actual = try reader.readColumn(gpa, 0, 0, .{});
    defer actual.deinit(gpa);
    try expectStrings(&actual, &strings);
}

test "[integration] - [writer dictionary]: a dictionary past its bound falls back to PLAIN for the rest of the chunk" {
    var batch = try stringBatch(gpa, &distinct_strings);
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false }}, .{ .dictionary = .byte_arrays, .max_page_rows = 4, .max_dictionary_page_bytes = 32 });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = distinct_strings.len }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    // The first two pages are dictionary encoded; the second one crosses the
    // bound, so the pages after it are PLAIN.
    try std.testing.expect(chunk.encodings.has(.rle_dictionary) and chunk.encodings.has(.plain));
    try std.testing.expect(chunk.dictionary_page_offset != null);
    const stats = chunk.statistics.?;
    try std.testing.expectEqualStrings("v0", stats.min_value.?);
    try std.testing.expectEqualStrings("v9", stats.max_value.?);
    try std.testing.expectEqual(@as(i64, 0), stats.null_count.?);
    var actual = try reader.readColumn(gpa, 0, 0, .{});
    defer actual.deinit(gpa);
    try expectStrings(&actual, &distinct_strings);
}

/// Writes `distinct_strings` with `options` and returns the byte length of the
/// chunk's dictionary page, from its start to the first data page.
fn dictionaryPageLength(options: zparq.writer.WriterOptions) !i64 {
    var batch = try stringBatch(gpa, &distinct_strings);
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false }}, options);
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = distinct_strings.len }});
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    return chunk.data_page_offset - chunk.dictionary_page_offset.?;
}

test "[regression] - [writer dictionary]: coalesced pages keep the dictionary within its bound" {
    // One value per page crosses the 32-byte bound at the sixth entry. Coalesced
    // pages must stop the dictionary at the same entry, not at the whole column.
    const per_value = try dictionaryPageLength(.{ .dictionary = .byte_arrays, .max_dictionary_page_bytes = 32, .max_page_rows = 1 });
    const coalesced = try dictionaryPageLength(.{ .dictionary = .byte_arrays, .max_dictionary_page_bytes = 32, .coalesce_pages = true });
    try std.testing.expectEqual(per_value, coalesced);
}

test "[failure] - [writer dictionary]: frees partial state on allocation failure" {
    try fallbackRoundtrip(gpa);
    try std.testing.checkAllAllocationFailures(gpa, fallbackRoundtrip, .{});
}

test "[unit] - [writer dictionary]: the policy picks the fixed-width types and PLAIN is kept when off" {
    const values = [_]i64{ 7, 7, 3, 7, 3, 9 };
    for ([_]struct { policy: zparq.writer.DictionaryPolicy, dictionary: bool }{
        .{ .policy = .byte_arrays, .dictionary = false },
        .{ .policy = .all, .dictionary = true },
        .{ .policy = .off, .dictionary = false },
    }) |case| {
        var batch = try requiredBatch(gpa, .int64, &values);
        defer batch.deinit(gpa);
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int64, .nullable = false }}, .{ .dictionary = case.policy });
        defer writer.deinit();
        try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = values.len }});
        try writer.finish();

        var reader = try zparq.openBuffer(gpa, output.written(), .{});
        defer reader.deinit();
        const chunk = reader.metadata.row_groups[0].columns[0];
        try std.testing.expectEqual(case.dictionary, chunk.encodings.has(.rle_dictionary));
        try std.testing.expectEqual(case.dictionary, chunk.dictionary_page_offset != null);
        var actual = try reader.readColumn(gpa, 0, 0, .{});
        defer actual.deinit(gpa);
        try support.expectValues(i64, &values, try actual.values(i64));
    }
}

/// A nullable BYTE_ARRAY batch; `valid[i]` false makes row i null.
fn nullableStrings(allocator: std.mem.Allocator, strings: []const []const u8, valid: []const bool) !zparq.ColumnChunk {
    var batch: zparq.ColumnChunk = .{ .physical_type = .byte_array, .max_definition_level = 1, .len = strings.len, .value_count = strings.len, .row_count = strings.len };
    errdefer batch.deinit(allocator);
    try batch.validity_bits.appendNTimes(allocator, 0, (strings.len + 7) / 8);
    try batch.offsets.append(allocator, 0);
    var nulls: usize = 0;
    for (strings, valid, 0..) |text, present, i| {
        if (present) {
            batch.validity_bits.items[i / 8] |= @as(u8, 1) << @intCast(i % 8);
            try batch.bytes.appendSlice(allocator, text);
        } else nulls += 1;
        try batch.offsets.append(allocator, @intCast(batch.bytes.items.len));
    }
    batch.null_slots = nulls;
    batch.null_entries = nulls;
    return batch;
}

test "[edge] - [writer dictionary]: an all-null column writes no dictionary page" {
    var batch = try nullableStrings(gpa, &.{ "", "", "", "" }, &.{ false, false, false, false });
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array }}, .{ .max_page_rows = 2 });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 4 }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    try std.testing.expect(chunk.dictionary_page_offset == null and !chunk.encodings.has(.rle_dictionary));
    try std.testing.expectEqual(@as(i64, 4), chunk.statistics.?.null_count.?);
    var actual = try reader.readColumn(gpa, 0, 0, .{});
    defer actual.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 4), actual.null_entries);
}

/// A nullable batch of one fixed-width physical type. `slots` holds one value
/// per row, including the rows that are null.
fn nullableFixed(allocator: std.mem.Allocator, physical: zparq.PhysicalType, slots: []const u8, valid: []const bool) !zparq.ColumnChunk {
    var batch: zparq.ColumnChunk = .{ .physical_type = physical, .max_definition_level = 1, .len = valid.len, .value_count = valid.len, .row_count = valid.len };
    errdefer batch.deinit(allocator);
    try batch.validity_bits.appendNTimes(allocator, 0, (valid.len + 7) / 8);
    var nulls: usize = 0;
    for (valid, 0..) |present, i| {
        if (present) batch.validity_bits.items[i / 8] |= @as(u8, 1) << @intCast(i % 8) else nulls += 1;
    }
    batch.null_slots = nulls;
    batch.null_entries = nulls;
    if (physical == .boolean) {
        // Booleans are bit-packed: row i is bit i of `slots`.
        try batch.value_bytes.appendNTimes(allocator, 0, (valid.len + 7) / 8);
        for (0..valid.len) |i| {
            if ((slots[i / 8] >> @intCast(i % 8)) & 1 == 1) batch.value_bytes.items[i / 8] |= @as(u8, 1) << @intCast(i % 8);
        }
    } else try batch.value_bytes.appendSlice(allocator, slots);
    return batch;
}

/// Writes four nullable flat columns (INT32 with extreme values, INT64, DOUBLE,
/// and a UTF-8 string column with repeats) with `options`, reads them back, and
/// compares every value and null. Rows 5 to 9 are null, so one page is all null.
fn encodingRoundtrip(allocator: std.mem.Allocator, options: zparq.writer.WriterOptions) !void {
    const rows = 24;
    const words = [_][]const u8{ "delta", "deltas", "delta", "", "dewy", "dew", "zebra", "delta" };
    var valid: [rows]bool = undefined;
    var narrow: [rows]i32 = undefined;
    var wide: [rows]i64 = undefined;
    var floats: [rows]f64 = undefined;
    var strings: [rows][]const u8 = undefined;
    var previous: i64 = 0;
    for (0..rows) |i| {
        valid[i] = i / 5 != 1 and i % 5 != 2;
        narrow[i] = switch (i % 4) {
            0 => std.math.maxInt(i32),
            1 => std.math.minInt(i32),
            2 => @intCast(i * 7),
            else => -@as(i32, @intCast(i)),
        };
        previous += if (i % 3 == 0) -1_000_000_007 else 1_000_000_007 * @as(i64, @intCast(i % 5));
        wide[i] = previous;
        floats[i] = if (i % 6 == 0) -0.0 else @as(f64, @floatFromInt(i)) / 4.0;
        strings[i] = words[i % words.len];
    }
    var columns = [_]zparq.ColumnChunk{
        try nullableFixed(gpa, .int32, std.mem.sliceAsBytes(&narrow), &valid),
        try nullableFixed(gpa, .int64, std.mem.sliceAsBytes(&wide), &valid),
        try nullableFixed(gpa, .double, std.mem.sliceAsBytes(&floats), &valid),
        try nullableStrings(gpa, &strings, &valid),
    };
    defer for (&columns) |*column| column.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const fields = [_]zparq.writer.Field{
        .{ .name = "i32", .physical_type = .int32 },
        .{ .name = "i64", .physical_type = .int64 },
        .{ .name = "f64", .physical_type = .double },
        .{ .name = "s", .physical_type = .byte_array, .utf8 = true },
    };
    var writer = try zparq.writer.Writer.init(allocator, &output.writer, &fields, options);
    defer writer.deinit();
    try writer.writeBatch(&.{
        .{ .batch = &columns[0], .offset = 0, .len = rows },
        .{ .batch = &columns[1], .offset = 0, .len = rows },
        .{ .batch = &columns[2], .offset = 0, .len = rows },
        .{ .batch = &columns[3], .offset = 0, .len = rows },
    });
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    for (&columns, 0..) |*expected, column| {
        var actual = try reader.readColumn(gpa, 0, column, .{});
        defer actual.deinit(gpa);
        try support.expectSameBatch(expected, &actual);
    }
}

/// The settings of the encoding round trips: delta and split encodings, delta
/// byte arrays, a dictionary that falls back partway (later pages then use the
/// delta encodings), coalesced pages, and compressed pages in both versions.
const encoding_cases = [_]zparq.writer.WriterOptions{
    .{ .max_page_rows = 5, .dictionary = .off, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_length_byte_array, .float = .byte_stream_split } },
    .{ .max_page_rows = 5, .dictionary = .off, .encodings = .{ .byte_array = .delta_byte_array } },
    .{ .max_page_rows = 5, .dictionary = .all, .max_dictionary_page_bytes = 24, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_byte_array, .float = .byte_stream_split } },
    .{ .max_page_rows = 7, .dictionary = .off, .coalesce_pages = true, .encodings = .{ .float = .byte_stream_split, .integer = .delta_binary_packed } },
    .{ .max_page_rows = 5, .compression = .snappy, .dictionary = .all, .max_dictionary_page_bytes = 24, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_length_byte_array, .float = .byte_stream_split, .boolean = .rle } },
    .{ .max_page_rows = 5, .compression = .zstd, .page_version = .v2, .dictionary = .off, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_byte_array, .float = .byte_stream_split, .boolean = .rle } },
};

test "[integration] - [writer encodings]: delta, byte stream split, and dictionary pages round-trip" {
    for (encoding_cases) |options| try encodingRoundtrip(gpa, options);
}

/// One case of `encoding_cases`, so each allocation sweep is its own test.
fn encodingCase(allocator: std.mem.Allocator, index: usize) !void {
    try encodingRoundtrip(allocator, encoding_cases[index]);
}

test "[failure] - [writer encodings]: frees partial state on allocation failure with delta and split encodings" {
    try std.testing.checkAllAllocationFailures(gpa, encodingCase, .{0});
}

test "[failure] - [writer encodings]: frees partial state on allocation failure with delta byte arrays" {
    try std.testing.checkAllAllocationFailures(gpa, encodingCase, .{1});
}

test "[failure] - [writer encodings]: frees partial state on allocation failure after a dictionary fallback" {
    try std.testing.checkAllAllocationFailures(gpa, encodingCase, .{2});
}

test "[failure] - [writer encodings]: frees partial state on allocation failure with coalesced pages" {
    try std.testing.checkAllAllocationFailures(gpa, encodingCase, .{3});
}

test "[unit] - [writer dictionary]: fixed-length binary and FLOAT values round-trip through dictionary pages" {
    const fixed_values = [_][4]u8{ .{ 1, 2, 3, 4 }, .{ 9, 9, 9, 9 }, .{ 1, 2, 3, 4 }, .{ 0, 0, 0, 0 }, .{ 9, 9, 9, 9 }, .{ 1, 2, 3, 4 } };
    var fixed = try requiredBatch(gpa, .fixed_len_byte_array, &fixed_values);
    defer fixed.deinit(gpa);
    fixed.type_length = 4;
    const float_values = [_]f32{ 1.5, -0.0, 1.5, 0.0, -0.0, 2.25 };
    var floats = try requiredBatch(gpa, .float, &float_values);
    defer floats.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const fields = [_]zparq.writer.Field{
        .{ .name = "b", .physical_type = .fixed_len_byte_array, .type_length = 4, .nullable = false },
        .{ .name = "f", .physical_type = .float, .nullable = false },
    };
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{ .dictionary = .all, .max_page_rows = 4 });
    defer writer.deinit();
    try writer.writeBatch(&.{ .{ .batch = &fixed, .offset = 0, .len = fixed_values.len }, .{ .batch = &floats, .offset = 0, .len = float_values.len } });
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    for (0..fields.len) |column| {
        try std.testing.expect(reader.metadata.row_groups[0].columns[column].encodings.has(.rle_dictionary));
    }
    var actual_fixed = try reader.readColumn(gpa, 0, 0, .{});
    defer actual_fixed.deinit(gpa);
    try support.expectSameBatch(&fixed, &actual_fixed);
    var actual_floats = try reader.readColumn(gpa, 0, 1, .{});
    defer actual_floats.deinit(gpa);
    try support.expectSameBatch(&floats, &actual_floats);
}

test "[integration] - [writer encodings]: boolean RLE pages round-trip with nulls" {
    const rows = 37;
    var valid: [rows]bool = undefined;
    var bits: [(rows + 7) / 8]u8 = @splat(0);
    for (0..rows) |i| {
        valid[i] = i % 7 != 3;
        if (i % 9 < 4) bits[i / 8] |= @as(u8, 1) << @intCast(i % 8);
    }
    var column = try nullableFixed(gpa, .boolean, &bits, &valid);
    defer column.deinit(gpa);
    for ([_]zparq.writer.WriterOptions{
        .{ .max_page_rows = 8, .encodings = .{ .boolean = .rle } },
        .{ .max_page_rows = 8, .encodings = .{ .boolean = .rle }, .coalesce_pages = true },
    }) |options| {
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "b", .physical_type = .boolean }}, options);
        defer writer.deinit();
        try writer.writeBatch(&.{.{ .batch = &column, .offset = 0, .len = rows }});
        try writer.finish();

        var reader = try zparq.openBuffer(gpa, output.written(), .{});
        defer reader.deinit();
        try std.testing.expect(reader.metadata.row_groups[0].columns[0].encodings.has(.rle));
        var actual = try reader.readColumn(gpa, 0, 0, .{});
        defer actual.deinit(gpa);
        try support.expectSameBatch(&column, &actual);
    }
}

test "[edge] - [writer encodings]: a delta page larger than its PLAIN size is still written" {
    // Sixteen values fill a page of 128 PLAIN bytes exactly. Their differences
    // span 64 bits, so the DELTA_BINARY_PACKED page is larger than the PLAIN one.
    var values: [16]i64 = undefined;
    for (&values, 0..) |*value, i| value.* = @as(i64, @intCast(i)) *% 0x5555_5555_5555_5555;
    var batch = try requiredBatch(gpa, .int64, &values);
    defer batch.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int64, .nullable = false }}, .{
        .max_page_rows = 16,
        .max_page_bytes = 128,
        .dictionary = .off,
        .encodings = .{ .integer = .delta_binary_packed },
    });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = values.len }});
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expect(reader.metadata.row_groups[0].columns[0].encodings.has(.delta_binary_packed));
    var actual = try reader.readColumn(gpa, 0, 0, .{});
    defer actual.deinit(gpa);
    try support.expectValues(i64, &values, try actual.values(i64));
}

/// Writes a nullable INT32, a nullable INT64, and a nullable FIXED_LEN_BYTE_ARRAY(3)
/// column with `options`, then reads them back and checks the values, the nulls,
/// and the encodings each chunk names. Rows 3 to 5 are null.
fn fixedEncodingRoundtrip(allocator: std.mem.Allocator, options: zparq.writer.WriterOptions, encodings: [3]zparq.Encoding) !void {
    const rows = 12;
    var valid: [rows]bool = undefined;
    var narrow: [rows]i32 = undefined;
    var wide: [rows]i64 = undefined;
    var fixed: [rows * 3]u8 = undefined;
    for (0..rows) |i| {
        valid[i] = i < 3 or i > 5;
        narrow[i] = @as(i32, @intCast(i)) * -1_000_003 + 17;
        wide[i] = (@as(i64, @intCast(i)) << 40) ^ 0x5a;
        fixed[i * 3] = 'k';
        fixed[i * 3 + 1] = @truncate(i / 3);
        fixed[i * 3 + 2] = @truncate(i * 37);
    }
    var columns = [_]zparq.ColumnChunk{
        try nullableFixed(gpa, .int32, std.mem.sliceAsBytes(&narrow), &valid),
        try nullableFixed(gpa, .int64, std.mem.sliceAsBytes(&wide), &valid),
        try nullableFixed(gpa, .fixed_len_byte_array, &fixed, &valid),
    };
    columns[2].type_length = 3;
    defer for (&columns) |*column| column.deinit(gpa);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const fields = [_]zparq.writer.Field{
        .{ .name = "i32", .physical_type = .int32 },
        .{ .name = "i64", .physical_type = .int64 },
        .{ .name = "fixed", .physical_type = .fixed_len_byte_array, .type_length = 3 },
    };
    var writer = try zparq.writer.Writer.init(allocator, &output.writer, &fields, options);
    defer writer.deinit();
    try writer.writeBatch(&.{
        .{ .batch = &columns[0], .offset = 0, .len = rows },
        .{ .batch = &columns[1], .offset = 0, .len = rows },
        .{ .batch = &columns[2], .offset = 0, .len = rows },
    });
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    for (&columns, encodings, 0..) |*expected, encoding, index| {
        try std.testing.expect(reader.metadata.row_groups[0].columns[index].encodings.has(encoding));
        var actual = try reader.readColumn(gpa, 0, index, .{});
        defer actual.deinit(gpa);
        try support.expectSameBatch(expected, &actual);
    }
}

test "[integration] - [writer encodings]: byte stream split integers and fixed-length values round-trip" {
    const options: zparq.writer.WriterOptions = .{ .max_page_rows = 5, .dictionary = .off, .encodings = .{ .integer = .byte_stream_split, .fixed_len_byte_array = .byte_stream_split } };
    const encodings = [_]zparq.Encoding{ .byte_stream_split, .byte_stream_split, .byte_stream_split };
    try fixedEncodingRoundtrip(gpa, options, encodings);
    try std.testing.checkAllAllocationFailures(gpa, fixedEncodingRoundtrip, .{ options, encodings });
}

test "[integration] - [writer encodings]: delta byte arrays of fixed-length values round-trip" {
    const options: zparq.writer.WriterOptions = .{ .max_page_rows = 5, .dictionary = .off, .encodings = .{ .fixed_len_byte_array = .delta_byte_array } };
    const encodings = [_]zparq.Encoding{ .plain, .plain, .delta_byte_array };
    try fixedEncodingRoundtrip(gpa, options, encodings);
    try std.testing.checkAllAllocationFailures(gpa, fixedEncodingRoundtrip, .{ options, encodings });
}

test "[integration] - [nested writer]: value encodings keep levels and records" {
    const options: zparq.writer.WriterOptions = .{ .max_page_rows = 2, .encodings = .{ .integer = .delta_binary_packed, .float = .byte_stream_split, .byte_array = .delta_byte_array, .boolean = .rle } };
    try nestedRoundtrip(gpa, options);
    try std.testing.checkAllAllocationFailures(gpa, nestedRoundtrip, .{options});
}

test "[failure] - [writer]: refuses each logical type it cannot write before any output" {
    // Each annotation is one the writer does not produce, so the schema is refused before the magic.
    const annotations = [_]zparq.LogicalType{
        .{ .variant = null },
        .{ .geometry = null },
        .{ .geography = .{ .crs = null, .algorithm = null } },
        .file,
        .{ .unrecognized = 99 },
    };
    for (annotations) |annotation| {
        const schema = [_]zparq.metadata.SchemaNode{
            .{ .name = "schema", .num_children = 1 },
            .{ .name = "x", .physical_type = .byte_array, .repetition = .required, .logical_type = annotation },
        };
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        try std.testing.expectError(error.UnsupportedType, zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{}));
        try std.testing.expectEqual(@as(usize, 0), output.written().len);
    }
}
