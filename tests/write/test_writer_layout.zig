//! What a caller decides about a written file beside its rows.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

const Writer = zparq.writer.Writer;
const Options = zparq.writer.WriterOptions;

/// `list`, an optional list of optional INT32 elements.
const list_schema = [_]zparq.metadata.SchemaNode{
    .{ .name = "schema", .num_children = 1 },
    .{ .name = "list", .repetition = .optional, .num_children = 1, .logical_type = .list },
    .{ .name = "list", .repetition = .repeated, .num_children = 1 },
    .{ .name = "element", .repetition = .optional, .physical_type = .int32 },
};

/// The rows of `list_schema` whose lengths are given, null for a null list. The elements
/// count up over the rows.
fn listBatch(lengths: []const ?usize) !zparq.ColumnChunk {
    var batch: zparq.ColumnChunk = .{ .physical_type = .int32, .max_definition_level = 3, .max_repetition_level = 1, .element_definition_level = 2 };
    errdefer batch.deinit(gpa);
    for (lengths) |length| {
        const count = length orelse 0;
        for (0..@max(count, 1)) |k| {
            try batch.rep_levels.append(gpa, @intFromBool(k > 0));
            try batch.def_levels.append(gpa, if (length == null) 0 else if (count == 0) 1 else 3);
            if (count == 0) {
                batch.null_entries += 1;
                continue;
            }
            try batch.value_bytes.appendSlice(gpa, std.mem.asBytes(&@as(i32, @intCast(batch.value_count))));
            batch.value_count += 1;
        }
        batch.row_count += 1;
    }
    batch.len = batch.def_levels.items.len;
    return batch;
}

/// Writes `batch` as one row group and returns the first row of each page, or none
/// without a page index. The rows must read back as they were, in one piece and from
/// each row on.
fn listPages(batch: *const zparq.ColumnChunk, options: Options, starts: *[64]i64) ![]const i64 {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.initSchema(gpa, &output.writer, &list_schema, options);
    defer writer.deinit();
    try writer.beginRowGroup(batch.row_count);
    try writer.appendLeaf(batch);
    try writer.endColumn();
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    var actual = try reader.readColumn(gpa, 0, 0, .{});
    defer actual.deinit(gpa);
    try std.testing.expectEqualSlices(u16, batch.def_levels.items, actual.definitionLevels().?);
    try std.testing.expectEqualSlices(u16, batch.rep_levels.items, actual.repetitionLevels().?);
    try support.expectValues(i32, try batch.values(i32), try actual.values(i32));
    const location = reader.metadata.row_groups[0].columns[0].offset_index orelse return &.{};
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(gpa);
    const pages = try zparq.metadata.parseOffsetIndex(gpa, try reader.indexBytes(&buffer, location));
    defer gpa.free(pages);
    for (pages, 0..) |page, i| starts[i] = page.first_row;
    return starts[0..pages.len];
}

test "[unit] - [writer pages]: a page of lists starts at a row, and a long row has a page of its own" {
    var batch = try listBatch(&.{ 1, 5, 2, 9, 0, null, 3 });
    defer batch.deinit(gpa);
    var starts: [64]i64 = undefined;
    // Up to four entries: row 0 | row 1, five entries | row 2 | row 3, nine | rows 4 and 5 | row 6.
    const expected = [_]i64{ 0, 1, 2, 3, 4, 6 };
    for ([_]Options{
        .{ .max_page_rows = 4 },
        .{ .max_page_rows = 4, .page_version = .v2 },
        .{ .max_page_rows = 4, .dictionary = .all },
        .{ .max_page_rows = 4, .dictionary = .off, .encodings = .{ .integer = .delta_binary_packed }, .compression = .zstd },
    }) |options| try std.testing.expectEqualSlices(i64, &expected, try listPages(&batch, options, &starts));
    // An entry costs 10 bytes over the page's 8, so 48 bytes hold four entries too.
    try std.testing.expectEqualSlices(i64, &expected, try listPages(&batch, .{ .max_page_bytes = 48, .dictionary = .off }, &starts));
    try std.testing.expectEqualSlices(i64, &.{0}, try listPages(&batch, .{}, &starts));
    try std.testing.expectEqual(@as(usize, 0), (try listPages(&batch, .{ .max_page_rows = 4, .page_index = false }, &starts)).len);
}

/// The entries and rows of each version 2 page of the only chunk of `bytes`, whose pages
/// are uncompressed. A header is: page type, sizes, checksum, then a struct of the counts.
fn countVersion2Rows(bytes: []const u8) !struct { pages: usize, rows: u64 } {
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    const span = try reader.chunkSpan(0, 0);
    var pages: usize = 0;
    var rows: u64 = 0;
    var at: usize = @intCast(span.start);
    while (at < span.declared) {
        // Fields are written in long form: a type byte, the zigzag id, and the value.
        var counts: [9]i64 = @splat(0);
        var inner = false;
        var size: usize = 0;
        while (bytes[at] != 0 or inner) {
            const kind = bytes[at];
            if (kind == 0) {
                inner = false;
                at += 1;
                continue;
            }
            const id = bytes[at + 1] >> 1;
            at += 2;
            if (kind == 12) {
                inner = true;
                continue;
            }
            if (kind == 1 or kind == 2) continue;
            var raw: u64 = 0;
            var shift: u6 = 0;
            while (true) : (shift += 7) {
                raw |= @as(u64, bytes[at] & 0x7f) << shift;
                at += 1;
                if (bytes[at - 1] < 0x80) break;
            }
            const value = @as(i64, @intCast(raw >> 1)) ^ -@as(i64, @intCast(raw & 1));
            if (inner) counts[id] = value else if (id == 3) size = @intCast(value);
        }
        at += 1 + size;
        pages += 1;
        rows += @intCast(counts[3]);
        try std.testing.expect(counts[3] > 0);
    }
    return .{ .pages = pages, .rows = rows };
}

test "[regression] - [writer pages]: a version 2 page never splits a row, with or without a page index" {
    var batch = try listBatch(&.{ 1, 5, 2, 9, 0, null, 3 });
    defer batch.deinit(gpa);
    for ([_]bool{ true, false }) |indexed| {
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try Writer.initSchema(gpa, &output.writer, &list_schema, .{ .max_page_rows = 4, .page_version = .v2, .page_index = indexed });
        defer writer.deinit();
        try writer.beginRowGroup(batch.row_count);
        try writer.appendLeaf(&batch);
        try writer.endColumn();
        try writer.finish();
        const found = try countVersion2Rows(output.written());
        // A page that starts inside a row would count none, and the rows would not add up.
        try std.testing.expectEqual(@as(usize, 6), found.pages);
        try std.testing.expectEqual(@as(u64, 7), found.rows);
    }
}

test "[edge] - [writer pages]: a value larger than a page is refused inside a long row too" {
    const schema = [_]zparq.metadata.SchemaNode{ list_schema[0], list_schema[1], list_schema[2], .{ .name = "element", .repetition = .optional, .physical_type = .byte_array } };
    var batch: zparq.ColumnChunk = .{ .physical_type = .byte_array, .max_definition_level = 3, .max_repetition_level = 1, .element_definition_level = 2 };
    defer batch.deinit(gpa);
    try batch.offsets.append(gpa, 0);
    for ([_]usize{ 30, 30, 70 }, 0..) |length, i| {
        try batch.rep_levels.append(gpa, @intFromBool(i > 0));
        try batch.def_levels.append(gpa, 3);
        try batch.bytes.appendNTimes(gpa, 'x', length);
        try batch.offsets.append(gpa, @intCast(batch.bytes.items.len));
    }
    batch.len = 3;
    batch.value_count = 3;
    batch.row_count = 1;
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.initSchema(gpa, &output.writer, &schema, .{ .max_page_bytes = 64, .dictionary = .off });
    defer writer.deinit();
    try writer.beginRowGroup(1);
    try std.testing.expectError(error.PageTooLarge, writer.appendLeaf(&batch));
}

test "[property] - [writer pages]: lists of any lengths read back, and each page holds what fits it" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    const random = prng.random();
    for (0..40) |_| {
        var lengths: [60]?usize = undefined;
        const rows = random.intRangeAtMost(usize, 1, lengths.len);
        for (lengths[0..rows]) |*length| length.* = if (random.uintLessThan(u8, 8) == 0) null else random.uintLessThan(usize, 20);
        var batch = try listBatch(lengths[0..rows]);
        defer batch.deinit(gpa);
        var starts: [64]i64 = undefined;
        const limit = random.intRangeAtMost(usize, 1, 30);
        const found = try listPages(&batch, .{ .max_page_rows = limit, .page_version = if (random.boolean()) .v1 else .v2, .dictionary = if (random.boolean()) .off else .all }, &starts);
        // Each page holds the rows that fit, or one row that does not.
        for (found, 0..) |start, i| {
            const end: usize = if (i + 1 < found.len) @intCast(found[i + 1]) else rows;
            var entries: usize = 0;
            for (lengths[@intCast(start)..end]) |length| entries += @max(length orelse 0, 1);
            try std.testing.expect(entries <= limit or end - @as(usize, @intCast(start)) == 1);
        }
    }
}
