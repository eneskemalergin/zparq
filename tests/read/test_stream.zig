//! Incremental column reads, borrowed ranges, and cursor failure cleanup.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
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

/// Streams one column in every row size of `row_sizes` and compares each
/// stream with the column read whole, which is read once for all sizes.
fn compare(reader: *zparq.Reader, group: usize, column: usize, row_sizes: []const usize) !void {
    var expected = try reader.readColumn(gpa, group, column, .{});
    defer expected.deinit(gpa);
    for (row_sizes) |rows| try compareRows(reader, &expected, group, column, rows);
}

fn compareRows(reader: *zparq.Reader, expected: *const zparq.ColumnChunk, group: usize, column: usize, rows: usize) !void {
    var cursor = try zparq.ColumnCursor.init(reader, group, column, .{ .max_rows = rows });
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
    try std.testing.expectEqual(expected.null_entries, nulls);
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
    // Each failure point reopens the file, so the sweep costs grow with the
    // allocation count. One plain, one dictionary, one Snappy, and one Zstd
    // fixture cover the page paths.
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
    // A declared size too small for the first page header stops the chunk. The
    // header is cut at the declared end, so it does not parse, as it does not
    // in the whole-column read of the same chunk.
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
    // flat_plain's columns: i32, s (byte array), and flba (fixed width). The boolean
    // column's bits cost two bytes for every eight rows, so no budget splits its page.
    const cases = [_]usize{ 1, 5, 6 };
    for (cases) |column| {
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
        for (0..view.len) |i| {
            const row = view.offset + i;
            try std.testing.expectEqual(whole.isNull(row), owned.isNull(i));
            if (whole.isNull(row)) continue;
            switch (whole.physical_type) {
                .boolean => try std.testing.expectEqual(whole.boolean(row), owned.boolean(i)),
                .int32 => try std.testing.expectEqual((try whole.values(i32))[row], (try owned.values(i32))[i]),
                .byte_array, .fixed_len_byte_array => try std.testing.expectEqualStrings(whole.byteArray(row), owned.byteArray(i)),
                else => return error.TestUnexpectedResult,
            }
        }
    }
}

/// Rows of the lending file, and rows of each of its pages.
const lend_rows = 3000;
const lend_page_rows = 1000;

/// Writes `lend_rows` rows in PLAIN pages of `lend_page_rows` rows with
/// `options`: a required INT64 `id` holding the row number, a required DOUBLE
/// `x` holding a quarter of it, and a nullable INT32 `n` holding it, null on
/// every seventh row. A cursor lends the values of `id` and `x` from each page.
fn lendingFile(options: zparq.writer.WriterOptions) !std.Io.Writer.Allocating {
    var ids: [lend_rows]i64 = undefined;
    var xs: [lend_rows]f64 = undefined;
    var ns: [lend_rows]i32 = undefined;
    var id_batch: zparq.ColumnChunk = .{ .physical_type = .int64, .len = lend_rows, .value_count = lend_rows, .row_count = lend_rows };
    defer id_batch.deinit(gpa);
    var x_batch: zparq.ColumnChunk = .{ .physical_type = .double, .len = lend_rows, .value_count = lend_rows, .row_count = lend_rows };
    defer x_batch.deinit(gpa);
    var n_batch: zparq.ColumnChunk = .{ .physical_type = .int32, .max_definition_level = 1, .len = lend_rows, .value_count = lend_rows, .row_count = lend_rows };
    defer n_batch.deinit(gpa);
    try n_batch.validity_bits.appendNTimes(gpa, 0, (lend_rows + 7) / 8);
    for (0..lend_rows) |row| {
        ids[row] = @intCast(row);
        xs[row] = @as(f64, @floatFromInt(row)) / 4;
        const present = row % 7 != 0;
        ns[row] = if (present) @intCast(row) else 0;
        if (present) n_batch.validity_bits.items[row / 8] |= @as(u8, 1) << @intCast(row % 8) else n_batch.null_slots += 1;
    }
    n_batch.null_entries = n_batch.null_slots;
    try id_batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&ids));
    try x_batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&xs));
    try n_batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&ns));
    var output: std.Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &lend_fields, options);
    defer writer.deinit();
    try writer.beginRowGroup(lend_rows);
    for ([_]*const zparq.ColumnChunk{ &id_batch, &x_batch, &n_batch }) |batch| {
        try writer.appendColumn(.{ .batch = batch, .offset = 0, .len = lend_rows });
        try writer.endColumn();
    }
    try writer.finish();
    return output;
}

const lend_fields = [_]zparq.writer.Field{
    .{ .name = "id", .physical_type = .int64, .nullable = false },
    .{ .name = "x", .physical_type = .double, .nullable = false },
    .{ .name = "n", .physical_type = .int32 },
};

/// Streams the three columns of the lending file in windows of 300 rows and
/// checks every value. The windows of `id` and `x` borrow their values, from
/// inside `buffer` when it is the reader's source and the pages are not
/// compressed; the windows of `n` hold nulls and copy theirs.
fn expectLent(reader: *zparq.Reader, buffer: ?[]const u8) !void {
    for (0..3) |column| {
        var cursor = try zparq.ColumnCursor.init(reader, 0, column, .{ .max_rows = 300 });
        defer cursor.deinit();
        var row: usize = 0;
        while (try cursor.next()) |view| {
            try std.testing.expectEqual(@as(usize, 0), view.offset);
            const lent = view.batch.borrowed_values;
            for (0..view.len) |i| {
                const at = row + i;
                switch (column) {
                    0 => try std.testing.expectEqual(@as(i64, @intCast(at)), (try view.values(i64))[i]),
                    1 => try std.testing.expectEqual(@as(f64, @floatFromInt(at)) / 4, (try view.values(f64))[i]),
                    else => {
                        try std.testing.expectEqual(at % 7 == 0, view.isNull(i));
                        if (!view.isNull(i)) try std.testing.expectEqual(@as(i32, @intCast(at)), (try view.values(i32))[i]);
                    },
                }
            }
            if (column == 2) {
                try std.testing.expectEqual(@as(?[]const u8, null), lent);
            } else {
                const bytes = lent orelse return error.TestUnexpectedResult;
                try std.testing.expectEqual(view.len * 8, bytes.len);
                try std.testing.expectEqual(@as(usize, 0), view.batch.value_bytes.items.len);
                if (buffer) |source| {
                    const start = @intFromPtr(source.ptr);
                    try std.testing.expect(@intFromPtr(bytes.ptr) >= start and @intFromPtr(bytes.ptr) + bytes.len <= start + source.len);
                }
            }
            row += view.len;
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
    for (cases) |options| {
        var file = try lendingFile(options);
        defer file.deinit();
        const bytes = file.written();
        var reader = try zparq.openBuffer(gpa, bytes, .{});
        defer reader.deinit();
        try expectLent(&reader, if (options.compression == .uncompressed) bytes else null);

        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "lend.parquet", .data = bytes });
        const handle = try tmp.dir.openFile(std.testing.io, "lend.parquet", .{});
        defer handle.close(std.testing.io);
        var file_reader = try zparq.openFile(gpa, std.testing.io, handle, .{});
        defer file_reader.deinit();
        try expectLent(&file_reader, null);
    }
}

test "[unit] - [view copy]: a copy of a lent view owns its values after the cursor moves on" {
    var file = try lendingFile(.{ .max_page_rows = lend_page_rows });
    defer file.deinit();
    var reader = try zparq.openBuffer(gpa, file.written(), .{});
    defer reader.deinit();
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 300 });
    var owned = owned: {
        defer cursor.deinit();
        _ = (try cursor.next()).?;
        const view = (try cursor.next()).?;
        try std.testing.expect(view.batch.borrowed_values != null);
        const copy = try view.copy(gpa);
        // The cursor reads on into the next page before it is released.
        while (try cursor.next()) |_| {}
        break :owned copy;
    };
    defer owned.deinit(gpa);
    try std.testing.expectEqual(@as(?[]const u8, null), owned.borrowed_values);
    try std.testing.expectEqual(@as(usize, 300), owned.valueCount());
    for (try owned.values(i64), 300..) |value, row| try std.testing.expectEqual(@as(i64, @intCast(row)), value);
}

/// The ways a writer takes a cursor's views.
const CopyRoute = enum { append_column, append_leaf, write_batch, buffered };

/// Copies the lending file into a new file through `route` with `options`,
/// reading its columns with cursors in step, and checks the new file against
/// the source. The cursors' windows of `id` and `x` are lent, so each route
/// reads borrowed values.
fn copyLent(route: CopyRoute, options: zparq.writer.WriterOptions) !void {
    var file = try lendingFile(.{ .max_page_rows = lend_page_rows, .compression = .uncompressed });
    defer file.deinit();
    var source = try zparq.openBuffer(gpa, file.written(), .{});
    defer source.deinit();
    var cursors: [3]zparq.ColumnCursor = undefined;
    for (&cursors, 0..) |*cursor, column| cursor.* = try zparq.ColumnCursor.init(&source, 0, column, .{ .max_rows = 300 });
    defer for (&cursors) |*cursor| cursor.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    // Each writer writes the file's leading magic, so only the route's own is made.
    // `appendLeaf` takes a writer made from a schema: the source's own.
    var writer: ?zparq.writer.Writer = switch (route) {
        .append_leaf => try zparq.writer.Writer.initSchema(gpa, &output.writer, source.metadata.schema, options),
        .append_column, .write_batch => try zparq.writer.Writer.init(gpa, &output.writer, &lend_fields, options),
        .buffered => null,
    };
    defer if (writer) |*w| w.deinit();
    var buffered: ?zparq.writer.BufferedWriter = if (route == .buffered) try zparq.writer.BufferedWriter.init(gpa, &output.writer, &lend_fields, .{ .max_group_rows = 1000, .writer = options }) else null;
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
    // Each page of 1,000 rows is read in windows of 300, 300, 300, and 100 rows.
    try std.testing.expectEqual(@as(usize, 12), windows);
    try std.testing.expectEqual(2 * windows, lent);
    if (buffered) |*b| try b.finish() else try writer.?.finish();
    var copy = try zparq.openBuffer(gpa, output.written(), .{});
    defer copy.deinit();
    for (0..3) |column| {
        var expected = try source.readColumn(gpa, 0, column, .{});
        defer expected.deinit(gpa);
        var offset: usize = 0;
        for (0..copy.metadata.row_groups.len) |group| {
            var actual = try copy.readColumn(gpa, group, column, .{});
            defer actual.deinit(gpa);
            for (0..actual.valueCount()) |i| {
                try std.testing.expectEqual(expected.isNull(offset + i), actual.isNull(i));
                switch (expected.physical_type) {
                    .int64 => try std.testing.expectEqual((try expected.values(i64))[offset + i], (try actual.values(i64))[i]),
                    .double => try std.testing.expectEqual((try expected.values(f64))[offset + i], (try actual.values(f64))[i]),
                    else => try std.testing.expectEqual((try expected.values(i32))[offset + i], (try actual.values(i32))[i]),
                }
            }
            offset += actual.valueCount();
        }
        try std.testing.expectEqual(@as(usize, lend_rows), offset);
    }
}

test "[integration] - [writer]: every writer route copies lent values into its pages" {
    // Page coalescing stages values in the writer; a dictionary writes each value
    // through the per-slot path. Both read the lent values one by one.
    const option_cases = [_]zparq.writer.WriterOptions{ .{}, .{ .coalesce_pages = true }, .{ .dictionary = .all } };
    for (option_cases) |options| {
        for (std.enums.values(CopyRoute)) |route| try copyLent(route, options);
    }
}

test "[unit] - [view copy]: a BOOLEAN view past the first rows copies its bits and nulls" {
    // 100 nullable BOOLEAN rows: row i is null when i % 7 == 3, else i % 3 == 0.
    const rows = 100;
    var column: zparq.ColumnChunk = .{ .physical_type = .boolean, .max_definition_level = 1, .len = rows, .value_count = rows, .row_count = rows };
    defer column.deinit(gpa);
    try column.value_bytes.appendNTimes(gpa, 0, (rows + 7) / 8);
    try column.validity_bits.appendNTimes(gpa, 0, (rows + 7) / 8);
    for (0..rows) |i| {
        if (i % 7 == 3) {
            column.null_slots += 1;
            continue;
        }
        column.validity_bits.items[i / 8] |= @as(u8, 1) << @intCast(i % 8);
        if (i % 3 == 0) column.value_bytes.items[i / 8] |= @as(u8, 1) << @intCast(i % 8);
    }
    column.null_entries = column.null_slots;
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    {
        var writer = try zparq.writer.Writer.init(gpa, &out.writer, &.{.{ .name = "flag", .physical_type = .boolean }}, .{});
        defer writer.deinit();
        try writer.beginRowGroup(rows);
        try writer.appendColumn(.{ .batch = &column, .offset = 0, .len = rows });
        try writer.endColumn();
        try writer.finish();
    }
    var reader = try zparq.openBuffer(gpa, out.written(), .{});
    defer reader.deinit();
    // Four bytes of output hold 16 rows: two bytes of bits and two of validity.
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_output_bytes = 4 });
    defer cursor.deinit();
    var copied: usize = 0;
    var past_first = false;
    while (try cursor.next()) |view| {
        past_first = past_first or view.offset > 0;
        var owned = try view.copy(gpa);
        defer owned.deinit(gpa);
        try std.testing.expectEqual(view.len, owned.rowCount());
        for (0..view.len) |k| {
            const row = copied + k;
            try std.testing.expectEqual(row % 7 == 3, owned.isNull(k));
            if (row % 7 != 3) try std.testing.expectEqual(row % 3 == 0, owned.boolean(k));
        }
        try std.testing.expectEqual(view.countTrue(), owned.countTrue());
        copied += view.len;
    }
    try std.testing.expectEqual(@as(usize, rows), copied);
    try std.testing.expect(past_first);
}
