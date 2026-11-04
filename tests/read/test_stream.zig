//! Incremental column reads, borrowed ranges, and cursor failure cleanup.

const std = @import("std");
const zarrow = @import("zarrow");
const support = @import("../support.zig");
const gpa = std.testing.allocator;
const fixtures = .{
    support.fixtures.zstd_v1,
    support.fixtures.zstd_v2,
    support.fixtures.delta_length_byte_array,
    support.fixtures.delta_byte_array,
    support.fixtures.delta_fixed,
    support.fixtures.gzip_v1,
    support.fixtures.gzip_v2,
    support.fixtures.byte_stream_split,
    support.fixtures.flat_plain,
    support.fixtures.dictionary_v2,
    support.fixtures.snappy_v1,
    support.fixtures.snappy_v2,
};

/// Streams one column in every row size of `row_sizes` and compares each
/// stream with the column read whole, which is read once for all sizes.
fn compare(reader: *zarrow.Reader, group: usize, column: usize, row_sizes: []const usize) !void {
    var expected = try reader.readColumn(gpa, group, column, .{});
    defer expected.deinit(gpa);
    for (row_sizes) |rows| try compareRows(reader, &expected, group, column, rows);
}

fn compareRows(reader: *zarrow.Reader, expected: *const zarrow.Batch, group: usize, column: usize, rows: usize) !void {
    var cursor = try zarrow.ColumnCursor.init(reader, group, column, .{ .max_rows = rows });
    defer cursor.deinit();
    var offset: usize = 0;
    var nulls: usize = 0;
    while (try cursor.next()) |view| {
        try std.testing.expect(view.len > 0 and view.len <= rows);
        nulls += view.nullCount();
        for (0..view.len) |i| {
            try std.testing.expectEqual(expected.isNull(offset + i), view.isNull(i));
            switch (expected.physical_type) {
                .boolean => try std.testing.expectEqual(expected.boolean(offset + i), view.boolean(i)),
                .int32 => try std.testing.expectEqual((try expected.values(i32))[offset + i], (try view.values(i32))[i]),
                .int64 => try std.testing.expectEqual((try expected.values(i64))[offset + i], (try view.values(i64))[i]),
                .float => try std.testing.expectEqual(@as(u32, @bitCast((try expected.values(f32))[offset + i])), @as(u32, @bitCast((try view.values(f32))[i]))),
                .double => try std.testing.expectEqual(@as(u64, @bitCast((try expected.values(f64))[offset + i])), @as(u64, @bitCast((try view.values(f64))[i]))),
                .byte_array, .fixed_len_byte_array => try std.testing.expectEqualSlices(u8, expected.byteArray(offset + i), view.byteArray(i)),
                else => return error.TestUnexpectedResult,
            }
        }
        offset += view.len;
    }
    try std.testing.expectEqual(expected.rowCount(), offset);
    try std.testing.expectEqual(expected.null_count, nulls);
    try std.testing.expectEqual(@as(?zarrow.BatchView, null), try cursor.next());
}

fn readStreaming(allocator: std.mem.Allocator, bytes: []const u8) !void {
    var reader = try zarrow.openBuffer(allocator, bytes, .{ .max_decode_bytes = 512 * 1024 });
    defer reader.deinit();
    for (0..reader.metadata.columns.len) |column| {
        var cursor = try zarrow.ColumnCursor.init(&reader, 0, column, .{ .max_rows = 3 });
        defer cursor.deinit();
        while (try cursor.next()) |_| {}
    }
}

fn readRows(allocator: std.mem.Allocator) !void {
    var reader = try zarrow.openBuffer(allocator, support.fixtures.nested, .{});
    defer reader.deinit();
    var cursor = try zarrow.RowCursor.init(&reader, 0, 0, .{ .max_output_bytes = 16 });
    defer cursor.deinit();
    if (cursor.next()) |_| return error.TestUnexpectedResult else |err| {
        if (err == error.OutOfMemory) return err;
        try std.testing.expectEqual(error.OutputTooLarge, err);
    }
    try std.testing.expectError(error.CursorFailed, cursor.next());
    cursor.rewind();
    try std.testing.expectError(error.OutputTooLarge, cursor.next());
    cursor.deinit();
    cursor = try zarrow.RowCursor.init(&reader, 0, 0, .{ .max_output_bytes = 1024 });
    var rows: usize = 0;
    while (try cursor.next()) |_| rows += 1;
    try std.testing.expectEqual(@as(usize, 4), rows);
}

fn readStringRows(allocator: std.mem.Allocator) !void {
    var reader = try zarrow.openBuffer(allocator, support.fixtures.nested_strings, .{});
    defer reader.deinit();
    var cursor = try zarrow.RowCursor.init(&reader, 0, 0, .{});
    defer cursor.deinit();
    var row: usize = 0;
    while (try cursor.next()) |batch| {
        try std.testing.expectEqual(batch.valueCount() + 1, batch.byteArrayOffsets().len);
        var lists = try batch.listView(allocator);
        defer lists.deinit(allocator);
        try std.testing.expectEqual(row == 0, lists.isNull(0));
        if (row == 2) try std.testing.expect(batch.isNull(0));
        if (row == 3) {
            try std.testing.expectEqualStrings("a", batch.byteArray(0));
            try std.testing.expect(batch.isNull(1));
            try std.testing.expectEqualStrings("bb", batch.byteArray(2));
        }
        row += 1;
    }
    try std.testing.expectEqual(@as(usize, 4), row);
}

test "[integration] - [column cursor]: page slices preserve values and null positions through both sources" {
    inline for (fixtures) |bytes| {
        var reader = try zarrow.openBuffer(gpa, bytes, .{});
        defer reader.deinit();
        for (0..reader.metadata.row_groups.len) |group| {
            for (0..reader.metadata.columns.len) |column| try compare(&reader, group, column, &.{ 1, 3, 8, 65_536 });
        }
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "input.parquet", .data = bytes });
        const file = try tmp.dir.openFile(std.testing.io, "input.parquet", .{});
        defer file.close(std.testing.io);
        var file_reader = try zarrow.openFile(gpa, std.testing.io, file, .{});
        defer file_reader.deinit();
        for (0..file_reader.metadata.columns.len) |column| try compare(&file_reader, 0, column, &.{3});
    }
}

test "[failure] - [column cursor]: releases partial state on allocation failures" {
    // Each failure point reopens the file, so the sweep costs grow with the
    // allocation count. One plain, one dictionary, one Snappy, and one Zstd
    // fixture cover the page paths; validation's leaks mode samples the rest.
    const swept = .{ support.fixtures.flat_plain, support.fixtures.dictionary_v2, support.fixtures.snappy_v1, support.fixtures.zstd_v1 };
    inline for (swept) |bytes| try std.testing.checkAllAllocationFailures(gpa, readStreaming, .{@as([]const u8, bytes)});
}

test "[failure] - [column cursor]: limits output, stored pages, and decode allocations" {
    var reader = try zarrow.openBuffer(gpa, fixtures[0], .{});
    defer reader.deinit();
    try std.testing.expectError(error.InvalidOptions, zarrow.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 0 }));
    var cursor = try zarrow.ColumnCursor.init(&reader, 0, 1, .{ .max_output_bytes = 9 });
    defer cursor.deinit();
    var rows: usize = 0;
    while (try cursor.next()) |view| {
        try std.testing.expect(view.len <= 2);
        rows += view.len;
    }
    try std.testing.expectEqual(@as(usize, 8), rows);
    var large_value = try zarrow.ColumnCursor.init(&reader, 0, 5, .{ .max_output_bytes = 16 });
    defer large_value.deinit();
    while (large_value.next()) |view| {
        if (view == null) return error.TestUnexpectedResult;
    } else |err| try std.testing.expectEqual(error.OutputTooLarge, err);
    try std.testing.expectError(error.CursorFailed, large_value.next());
    var page_limit = try zarrow.ColumnCursor.init(&reader, 0, 1, .{ .max_stored_page_bytes = 0 });
    defer page_limit.deinit();
    try std.testing.expectError(error.PageTooLarge, page_limit.next());
    reader.options.max_decode_bytes = 0;
    var decode_limit = try zarrow.ColumnCursor.init(&reader, 0, 1, .{});
    defer decode_limit.deinit();
    try std.testing.expectError(error.DecodeTooLarge, decode_limit.next());
}

test "[integration] - [column cursor]: reuses page storage across selections and rewind" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.dictionary_v2, .{});
    defer reader.deinit();
    var cursor = try zarrow.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 2 });
    defer cursor.deinit();
    for (0..3) |_| {
        try cursor.select(1, 1);
        var count: usize = 0;
        while (try cursor.next()) |view| count += view.len;
        try std.testing.expectEqual(@as(usize, 4), count);
        try cursor.select(0, 0);
        const first = (try cursor.next()).?;
        try std.testing.expectEqualSlices(i64, &.{ 1, 0 }, try first.values(i64));
        var owned = try first.copy(gpa);
        defer owned.deinit(gpa);
        cursor.rewind();
        _ = try cursor.next();
        try std.testing.expectEqualSlices(i64, &.{ 1, 0 }, try owned.values(i64));
        try std.testing.expect(owned.isNull(1));
    }
}

test "[failure] - [column cursor]: failed selection preserves views and rewind clears errors" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.dictionary_v2, .{});
    defer reader.deinit();
    var cursor = try zarrow.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 2 });
    defer cursor.deinit();
    const first = (try cursor.next()).?;
    try std.testing.expectError(error.RowGroupOutOfRange, cursor.select(99, 0));
    try std.testing.expectError(error.ColumnOutOfRange, cursor.select(0, 99));
    try std.testing.expectEqualSlices(i64, &.{ 1, 0 }, try first.values(i64));
    try std.testing.expectEqualSlices(i64, &.{ 2, 1 }, try (try cursor.next()).?.values(i64));
    cursor.options.max_output_bytes = 1;
    cursor.rewind();
    try std.testing.expectError(error.OutputTooLarge, cursor.next());
    try std.testing.expectError(error.CursorFailed, cursor.next());
    cursor.options.max_output_bytes = 4096;
    cursor.rewind();
    try std.testing.expectEqualSlices(i64, &.{ 1, 0 }, try (try cursor.next()).?.values(i64));
    cursor.options.max_header_bytes = 1;
    cursor.rewind();
    try std.testing.expectError(error.HeaderTooLarge, cursor.next());
    cursor.options.max_header_bytes = 64 * 1024;
    try cursor.select(1, 1);
    _ = try cursor.next();
    cursor.options.max_decode_bytes = 1;
    try cursor.select(0, 0);
    try std.testing.expectError(error.DecodeTooLarge, cursor.next());
}

test "[edge] - [column cursor]: exact string output budget and declared-size truncation" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var cursor = try zarrow.ColumnCursor.init(&reader, 0, 5, .{ .max_rows = 1, .max_output_bytes = 10 });
    defer cursor.deinit();
    const view = (try cursor.next()).?;
    try std.testing.expectEqualStrings("a", view.byteArray(0));
    cursor.options.max_output_bytes = 9;
    cursor.rewind();
    try std.testing.expectError(error.OutputTooLarge, cursor.next());
    cursor.options.max_output_bytes = 1024;
    cursor.rewind();
    // A declared size too small for the first page header stops the chunk. The
    // header is cut at the declared end, so it does not parse, as it does not
    // in the whole-column read of the same chunk.
    reader.metadata.row_groups[0].columns[5].total_compressed_size = 1;
    try cursor.select(0, 5);
    try std.testing.expectError(error.InvalidThrift, cursor.next());
}

test "[integration] - [row cursor]: preserves complete repeated records and null containers" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var cursor = try zarrow.RowCursor.init(&reader, 0, 0, .{});
    defer cursor.deinit();
    const expected = [_][]const i32{ &.{ 1, 2 }, &.{}, &.{}, &.{ 3, 0, 4 } };
    for (0..2) |_| {
        for (expected, 0..) |values, row| {
            const batch = (try cursor.next()).?;
            try std.testing.expectEqual(@as(usize, 1), batch.rowCount());
            try std.testing.expectEqualSlices(i32, values, try batch.values(i32));
            var lists = try batch.listView(gpa);
            defer lists.deinit(gpa);
            try std.testing.expectEqual(row == 1, lists.isNull(0));
        }
        try std.testing.expectEqual(@as(?*const zarrow.Batch, null), try cursor.next());
        cursor.rewind();
    }
}

test "[failure] - [row cursor]: bounds oversized records and cleans up partial output" {
    try readRows(gpa);
    try std.testing.checkAllAllocationFailures(gpa, readRows, .{});
}

test "[integration] - [row cursor]: retains binary offset sentinels for empty and null lists" {
    try readStringRows(gpa);
    try std.testing.checkAllAllocationFailures(gpa, readStringRows, .{});
}

test "[failure] - [column cursor]: refuses repeated leaves and external chunks at selection" {
    var nested = try zarrow.openBuffer(gpa, support.fixtures.nested, .{});
    defer nested.deinit();
    try std.testing.expectError(error.UnsupportedNesting, zarrow.ColumnCursor.init(&nested, 0, 0, .{}));

    var reader = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[1].file_path = "other.parquet";
    try std.testing.expectError(error.ExternalColumnChunk, zarrow.ColumnCursor.init(&reader, 0, 1, .{}));
}
