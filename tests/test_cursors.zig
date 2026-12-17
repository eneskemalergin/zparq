//! Columns read by a cursor: steps of any size give the rows of the whole column, views may borrow
//! from a page, and a cursor that failed stays failed.
//!
//! The lending file has PLAIN pages, so the views of its required columns lie in the page and are
//! not copied. Each way of writing has to take such views.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("support.zig");

const Table = support.Table;
const gpa = std.testing.allocator;

const fixtures = .{
    support.fixtures.brotli_v1,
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

fn compare(reader: *zparq.Reader, group: usize, column: usize, row_sizes: []const usize) !void {
    var expected = try reader.readColumn(gpa, group, column, .{});
    defer expected.deinit(gpa);
    for (row_sizes) |rows| try compareRows(reader, &expected, group, column, rows);
}

fn compareRows(reader: *zparq.Reader, expected: *const zparq.ColumnChunk, group: usize, column: usize, rows: usize) !void {
    var cursor = try zparq.ColumnCursor.init(reader, group, column, .{ .max_rows = rows });
    defer cursor.deinit();
    var offset: usize = 0;
    while (try cursor.next()) |view| {
        try std.testing.expect(view.len > 0 and view.len <= rows);
        try support.expectSameSlots(.{ .batch = expected, .offset = offset, .len = view.len }, view);
        offset += view.len;
    }
    try std.testing.expectEqual(expected.rowCount(), offset);
    try std.testing.expectEqual(@as(?zparq.ColumnView, null), try cursor.next());
}

fn readStreaming(allocator: std.mem.Allocator, bytes: []const u8) !void {
    var reader = try zparq.openBuffer(allocator, bytes, .{ .max_decode_bytes = 512 * 1024 });
    defer reader.deinit();
    for (0..reader.metadata.columns.len) |column| {
        var cursor = try zparq.ColumnCursor.init(&reader, 0, column, .{ .max_rows = 3 });
        defer cursor.deinit();
        while (try cursor.next()) |_| {}
    }
}

test "[integration] - [column cursor]: page slices preserve values and null positions through both sources" {
    inline for (fixtures) |bytes| {
        var reader = try zparq.openBuffer(gpa, bytes, .{});
        defer reader.deinit();
        for (0..reader.metadata.row_groups.len) |group| {
            for (0..reader.metadata.columns.len) |column| try compare(&reader, group, column, &.{ 1, 3, 8, 65_536 });
        }
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "input.parquet", .data = bytes });
        const file = try tmp.dir.openFile(std.testing.io, "input.parquet", .{});
        defer file.close(std.testing.io);
        var file_reader = try zparq.openFile(gpa, std.testing.io, file, .{});
        defer file_reader.deinit();
        for (0..file_reader.metadata.columns.len) |column| try compare(&file_reader, 0, column, &.{3});
    }
}

test "[failure] - [column cursor]: releases partial state on allocation failures" {
    const swept = .{ support.fixtures.flat_plain, support.fixtures.dictionary_v2, support.fixtures.snappy_v1, support.fixtures.zstd_v1 };
    inline for (swept) |bytes| try std.testing.checkAllAllocationFailures(gpa, readStreaming, .{@as([]const u8, bytes)});
}

test "[failure] - [column cursor]: limits output, stored pages, and decode allocations" {
    var reader = try zparq.openBuffer(gpa, fixtures[0], .{});
    defer reader.deinit();
    try std.testing.expectError(error.InvalidOptions, zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 0 }));
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 1, .{ .max_output_bytes = 9 });
    defer cursor.deinit();
    var rows: usize = 0;
    while (try cursor.next()) |view| {
        try std.testing.expect(view.len <= 2);
        rows += view.len;
    }
    try std.testing.expectEqual(@as(usize, 8), rows);
    var large_value = try zparq.ColumnCursor.init(&reader, 0, 5, .{ .max_output_bytes = 16 });
    defer large_value.deinit();
    while (large_value.next()) |view| {
        if (view == null) return error.TestUnexpectedResult;
    } else |err| try std.testing.expectEqual(error.OutputTooLarge, err);
    try std.testing.expectError(error.CursorFailed, large_value.next());
    var page_limit = try zparq.ColumnCursor.init(&reader, 0, 1, .{ .max_stored_page_bytes = 0 });
    defer page_limit.deinit();
    try std.testing.expectError(error.PageTooLarge, page_limit.next());
    reader.options.max_decode_bytes = 0;
    var decode_limit = try zparq.ColumnCursor.init(&reader, 0, 1, .{});
    defer decode_limit.deinit();
    try std.testing.expectError(error.DecodeTooLarge, decode_limit.next());
}

test "[integration] - [column cursor]: reuses page storage across selections and rewind" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_v2, .{});
    defer reader.deinit();
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 2 });
    defer cursor.deinit();
    for (0..3) |_| {
        try cursor.select(1, 1);
        var count: usize = 0;
        while (try cursor.next()) |view| count += view.len;
        try std.testing.expectEqual(@as(usize, 4), count);
        try cursor.select(0, 0);
        const first = (try cursor.next()).?;
        try support.expectValues(i64, &.{ 1, 0 }, try first.values(i64));
        var owned = try first.copy(gpa);
        defer owned.deinit(gpa);
        cursor.rewind();
        _ = try cursor.next();
        try support.expectValues(i64, &.{ 1, 0 }, try owned.values(i64));
        try std.testing.expect(owned.isNull(1));
    }
}

test "[failure] - [column cursor]: failed selection preserves views and rewind clears errors" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_v2, .{});
    defer reader.deinit();
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 2 });
    defer cursor.deinit();
    const first = (try cursor.next()).?;
    try std.testing.expectError(error.RowGroupOutOfRange, cursor.select(99, 0));
    try std.testing.expectError(error.ColumnOutOfRange, cursor.select(0, 99));
    try support.expectValues(i64, &.{ 1, 0 }, try first.values(i64));
    try support.expectValues(i64, &.{ 2, 1 }, try (try cursor.next()).?.values(i64));
    cursor.options.max_output_bytes = 1;
    cursor.rewind();
    try std.testing.expectError(error.OutputTooLarge, cursor.next());
    try std.testing.expectError(error.CursorFailed, cursor.next());
    cursor.options.max_output_bytes = 4096;
    cursor.rewind();
    try support.expectValues(i64, &.{ 1, 0 }, try (try cursor.next()).?.values(i64));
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
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 5, .{ .max_rows = 1, .max_output_bytes = 10 });
    defer cursor.deinit();
    const view = (try cursor.next()).?;
    try std.testing.expectEqualStrings("a", view.byteArray(0));
    cursor.options.max_output_bytes = 9;
    cursor.rewind();
    try std.testing.expectError(error.OutputTooLarge, cursor.next());
    cursor.options.max_output_bytes = 1024;
    cursor.rewind();
    reader.metadata.row_groups[0].columns[5].total_compressed_size = 1;
    try cursor.select(0, 5);
    try std.testing.expectError(error.InvalidThrift, cursor.next());
}

test "[failure] - [column cursor]: refuses repeated leaves and external chunks at selection" {
    var nested = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer nested.deinit();
    try std.testing.expectError(error.UnsupportedNesting, zparq.ColumnCursor.init(&nested, 0, 0, .{}));

    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[1].file_path = "other.parquet";
    try std.testing.expectError(error.ExternalColumnChunk, zparq.ColumnCursor.init(&reader, 0, 1, .{}));
}

test "[failure] - [column cursor]: refuses a repeated leaf of an empty row group without leaking" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.empty_row_group, .{});
    defer reader.deinit();
    try std.testing.expectError(error.UnsupportedNesting, zparq.ColumnCursor.init(&reader, 0, 1, .{}));
}

test "[edge] - [column cursor]: selecting a leaf of an empty row group reads no values and leaks nothing" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.empty_row_group, .{});
    defer reader.deinit();
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{});
    defer cursor.deinit();
    try cursor.select(0, 0);
    try std.testing.expect((try cursor.next()) == null);
}

test "[unit] - [view copy]: a view past the first rows copies its own values for each leaf kind" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    for ([_][]const u8{ "i32", "s", "flba" }) |name| {
        const column = reader.findColumn(name).?;
        var whole = try reader.readColumn(gpa, 0, column, .{});
        defer whole.deinit(gpa);
        var cursor = try zparq.ColumnCursor.init(&reader, 0, column, .{ .max_rows = 8, .max_output_bytes = 16 });
        defer cursor.deinit();
        _ = (try cursor.next()).?;
        const view = (try cursor.next()).?;
        try std.testing.expect(view.offset > 0);
        var owned = try view.copy(gpa);
        defer owned.deinit(gpa);

        try std.testing.expectEqual(view.len, owned.rowCount());
        try support.expectSameSlots(.{ .batch = &whole, .offset = view.offset, .len = view.len }, support.whole(&owned));
    }
}

const lend_rows = 3000;
const lend_page_rows = 1000;

fn lendingTable(arena: std.mem.Allocator) !Table {
    var ids: [lend_rows]i64 = undefined;
    var xs: [lend_rows]f64 = undefined;
    var ns: [lend_rows]?i32 = undefined;
    for (&ids, &xs, &ns, 0..) |*id, *x, *n, row| {
        id.* = @intCast(row);
        x.* = @as(f64, @floatFromInt(row)) / 4;
        n.* = if (row % 7 != 0) @intCast(row) else null;
    }
    return .of(arena, .{ .id = &ids, .x = &xs, .n = &ns });
}

fn expectLent(reader: *zparq.Reader, columns: []const zparq.ColumnChunk, buffer: ?[]const u8) !void {
    for (columns, 0..) |*expected, column| {
        var cursor = try zparq.ColumnCursor.init(reader, 0, column, .{ .max_rows = 300 });
        defer cursor.deinit();
        var row: usize = 0;
        while (try cursor.next()) |view| {
            try std.testing.expectEqual(@as(usize, 0), view.offset);
            try support.expectSameSlots(.{ .batch = expected, .offset = row, .len = view.len }, view);
            row += view.len;
            if (column == 2) {
                try std.testing.expectEqual(@as(?[]const u8, null), view.batch.borrowed_values);
                continue;
            }
            const bytes = view.batch.borrowed_values orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(view.len * 8, bytes.len);
            try std.testing.expectEqual(@as(usize, 0), view.batch.value_bytes.items.len);
            if (buffer) |source| {
                const start = @intFromPtr(source.ptr);
                try std.testing.expect(@intFromPtr(bytes.ptr) >= start and @intFromPtr(bytes.ptr) + bytes.len <= start + source.len);
            }
        }
        try std.testing.expectEqual(@as(usize, lend_rows), row);
    }
}

test "[integration] - [column cursor]: a page whose values are all present lends them through both sources" {
    const cases = [_]zparq.writer.WriterOptions{
        .{ .max_page_rows = lend_page_rows, .compression = .uncompressed },
        .{ .max_page_rows = lend_page_rows, .compression = .snappy, .page_version = .v2 },
        .{ .max_page_rows = lend_page_rows, .compression = .zstd },
    };
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try lendingTable(arena.allocator());
    for (cases) |options| {
        const bytes = try table.file(options, Table.one_group);
        defer gpa.free(bytes);
        var reader = try zparq.openBuffer(gpa, bytes, .{});
        defer reader.deinit();
        try expectLent(&reader, table.columns, if (options.compression == .uncompressed) bytes else null);

        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "lend.parquet", .data = bytes });
        const handle = try tmp.dir.openFile(std.testing.io, "lend.parquet", .{});
        defer handle.close(std.testing.io);
        var file_reader = try zparq.openFile(gpa, std.testing.io, handle, .{});
        defer file_reader.deinit();
        try expectLent(&file_reader, table.columns, null);
    }
}

test "[unit] - [view copy]: a copy of a lent view owns its values after the cursor moves on" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const bytes = try (try lendingTable(arena.allocator())).file(.{ .max_page_rows = lend_page_rows }, Table.one_group);
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 300 });
    var owned = owned: {
        defer cursor.deinit();
        _ = (try cursor.next()).?;
        const view = (try cursor.next()).?;
        try std.testing.expect(view.batch.borrowed_values != null);
        const copy = try view.copy(gpa);
        while (try cursor.next()) |_| {}
        break :owned copy;
    };
    defer owned.deinit(gpa);
    try std.testing.expectEqual(@as(?[]const u8, null), owned.borrowed_values);
    try std.testing.expectEqual(@as(usize, 300), owned.valueCount());
    for (try owned.values(i64), 300..) |value, row| try std.testing.expectEqual(@as(i64, @intCast(row)), value);
}

const CopyRoute = enum { append_column, append_leaf, write_batch, buffered };

fn copyLent(route: CopyRoute, options: zparq.writer.WriterOptions) !void {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try lendingTable(arena.allocator());
    const bytes = try table.file(.{ .max_page_rows = lend_page_rows, .compression = .uncompressed }, Table.one_group);
    defer gpa.free(bytes);
    var source = try zparq.openBuffer(gpa, bytes, .{});
    defer source.deinit();
    var cursors: [3]zparq.ColumnCursor = undefined;
    for (&cursors, 0..) |*cursor, column| cursor.* = try zparq.ColumnCursor.init(&source, 0, column, .{ .max_rows = 300 });
    defer for (&cursors) |*cursor| cursor.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer: ?zparq.writer.Writer = switch (route) {
        .append_leaf => try zparq.writer.Writer.initSchema(gpa, &output.writer, source.metadata.schema, options),
        .append_column, .write_batch => try zparq.writer.Writer.init(gpa, &output.writer, table.fields, options),
        .buffered => null,
    };
    defer if (writer) |*w| w.deinit();
    var buffered: ?zparq.writer.BufferedWriter = if (route == .buffered) try zparq.writer.BufferedWriter.init(gpa, &output.writer, table.fields, .{ .max_group_rows = 1000, .writer = options }) else null;
    defer if (buffered) |*b| b.deinit();
    var lent: usize = 0;
    var windows: usize = 0;
    rows: while (true) {
        var views: [3]zparq.ColumnView = undefined;
        for (&views, &cursors) |*view, *cursor| view.* = try cursor.next() orelse break :rows;
        windows += 1;
        for (views[0..2]) |view| lent += @intFromBool(view.batch.borrowed_values != null);
        if (buffered) |*b| {
            try b.writeBatch(&views);
        } else if (route == .write_batch) {
            try writer.?.writeBatch(&views);
        } else {
            try writer.?.beginRowGroup(views[0].len);
            for (views) |view| {
                if (route == .append_column) try writer.?.appendColumn(view) else try writer.?.appendLeaf(view.batch);
                try writer.?.endColumn();
            }
        }
    }
    try std.testing.expectEqual(@as(usize, 12), windows);
    try std.testing.expectEqual(2 * windows, lent);
    if (buffered) |*b| try b.finish() else try writer.?.finish();
    var copy = try zparq.openBuffer(gpa, output.written(), .{});
    defer copy.deinit();
    try support.expectColumns(&copy, table.columns);
}

test "[integration] - [writer]: every writer route copies lent values into its pages" {
    const option_cases = [_]zparq.writer.WriterOptions{ .{}, .{ .coalesce_pages = true }, .{ .dictionary = .all } };
    for (option_cases) |options| {
        for (std.enums.values(CopyRoute)) |route| try copyLent(route, options);
    }
}

test "[unit] - [view copy]: a BOOLEAN view past the first rows copies its bits and nulls" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var flags: [100]?bool = undefined;
    for (&flags, 0..) |*flag, i| flag.* = if (i % 7 == 3) null else i % 3 == 0;
    const table: Table = try .of(arena.allocator(), .{&flags});
    const bytes = try table.file(.{}, Table.one_group);
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    const bits_and_validity_of_16_rows = 4;
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_output_bytes = bits_and_validity_of_16_rows });
    defer cursor.deinit();
    var copied: usize = 0;
    var past_first = false;
    while (try cursor.next()) |view| {
        past_first = past_first or view.offset > 0;
        var owned = try view.copy(gpa);
        defer owned.deinit(gpa);
        try std.testing.expectEqual(view.len, owned.rowCount());
        try support.expectSameSlots(.{ .batch = &table.columns[0], .offset = copied, .len = view.len }, support.whole(&owned));
        try std.testing.expectEqual(view.countTrue(), owned.countTrue());
        copied += view.len;
    }
    try std.testing.expectEqual(flags.len, copied);
    try std.testing.expect(past_first);
}
