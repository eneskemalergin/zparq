//! The dictionary policy `auto`, the default: a column chunk has a dictionary as long as it is
//! smaller with it.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");

const gpa = std.testing.allocator;
const Options = zparq.writer.WriterOptions;
const rows = 40_000;

/// Writes INT64 columns of `rows` values each as one row group.
fn writeNumbers(columns: []const [rows]i64, options: Options) !std.Io.Writer.Allocating {
    var output: std.Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    var fields: [8]zparq.writer.Field = undefined;
    for (fields[0..columns.len], names[0..columns.len]) |*field, name| field.* = .{ .name = name, .physical_type = .int64, .nullable = false };
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, fields[0..columns.len], options);
    defer writer.deinit();
    try writer.beginRowGroup(rows);
    for (columns) |*values| {
        var batch: zparq.ColumnChunk = .{ .physical_type = .int64, .len = rows, .value_count = rows, .row_count = rows };
        defer batch.deinit(gpa);
        try batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(values));
        try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = rows });
        try writer.endColumn();
    }
    try writer.finish();
    return output;
}

const names = [_][]const u8{ "distinct", "few", "drawn", "turning", "e", "f", "g", "h" };

/// Distinct values, for which a dictionary only costs, values drawn from 100, for which it
/// pays, those drawn from 9,000, which are mostly new on the first page and seldom later, and
/// a column that changes from 100 values to distinct ones.
fn numbers(columns: *[4][rows]i64) void {
    var prng = std.Random.DefaultPrng.init(1);
    const random = prng.random();
    var pool: [9000]i64 = undefined;
    random.bytes(std.mem.sliceAsBytes(&pool));
    for (0..rows) |i| {
        columns[0][i] = random.int(i64);
        columns[1][i] = pool[random.uintLessThan(usize, 100)];
        columns[2][i] = pool[random.uintLessThan(usize, pool.len)];
        columns[3][i] = if (i < 12_000) pool[random.uintLessThan(usize, 100)] else random.int(i64);
    }
}

test "[unit] - [auto dictionary]: a chunk is about as small as the smaller of both forms" {
    const columns = try gpa.create([4][rows]i64);
    defer gpa.destroy(columns);
    numbers(columns);
    for ([_]zparq.Codec{ .uncompressed, .snappy, .zstd }) |codec| {
        var sizes: [3][4]i64 = undefined;
        for ([_]zparq.writer.DictionaryPolicy{ .off, .all, .auto }, &sizes) |policy, *of_policy| {
            const defaults: Options = .{ .compression = codec };
            try std.testing.expectEqual(.auto, defaults.dictionary);
            var file = try writeNumbers(columns, .{ .compression = codec, .dictionary = policy });
            defer file.deinit();
            var reader = try zparq.openBuffer(gpa, file.written(), .{});
            defer reader.deinit();
            const chunks = reader.metadata.row_groups[0].columns;
            for (of_policy, chunks) |*size, chunk| size.* = chunk.total_compressed_size;
            if (policy != .auto) continue;
            for ([_]bool{ false, true, true, true }, chunks) |dictionary, chunk| {
                try std.testing.expectEqual(dictionary, chunk.dictionary_page_offset != null);
                try std.testing.expectEqual(dictionary, chunk.encodings.has(.rle_dictionary));
            }
            for (columns, 0..) |*values, column| {
                var actual = try reader.readColumn(gpa, 0, column, .{});
                defer actual.deinit(gpa);
                try support.expectValues(i64, values, try actual.values(i64));
            }
        }
        const off, const all, const auto = sizes;
        try std.testing.expectEqual(off[0], auto[0]);
        try std.testing.expectEqual(all[1], auto[1]);
        try std.testing.expectEqual(all[2], auto[2]);
        // A dictionary that has begun ends when the values turn, at the cost of a page's indices.
        try std.testing.expect(auto[3] < all[3]);
        try std.testing.expect(@divFloor(auto[3] * 100, @min(off[3], all[3])) <= 105);
    }
}

test "[unit] - [auto dictionary]: a chunk of one page has the smaller form, byte arrays too" {
    var text: std.ArrayList(u8) = .empty;
    defer text.deinit(gpa);
    // 40 names that are all different, and 40 of which three are.
    for ([_]struct { distinct: usize, dictionary: bool }{ .{ .distinct = 40, .dictionary = false }, .{ .distinct = 3, .dictionary = true } }) |case| {
        var batch: zparq.ColumnChunk = .{ .physical_type = .byte_array, .len = 40, .value_count = 40, .row_count = 40 };
        defer batch.deinit(gpa);
        try batch.offsets.append(gpa, 0);
        for (0..40) |i| {
            try batch.bytes.print(gpa, "name {d}", .{i % case.distinct});
            try batch.offsets.append(gpa, @intCast(batch.bytes.items.len));
        }
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false }}, .{ .dictionary = .auto });
        defer writer.deinit();
        try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = 40 }});
        try writer.finish();
        var reader = try zparq.openBuffer(gpa, output.written(), .{});
        defer reader.deinit();
        try std.testing.expectEqual(case.dictionary, reader.metadata.row_groups[0].columns[0].dictionary_page_offset != null);
        var actual = try reader.readColumn(gpa, 0, 0, .{});
        defer actual.deinit(gpa);
        for (0..40) |i| try std.testing.expectEqualStrings(batch.byteArray(i), actual.byteArray(i));
    }
}

test "[unit] - [auto dictionary]: a column's own setting comes before the policy" {
    const columns = try gpa.create([4][rows]i64);
    defer gpa.destroy(columns);
    numbers(columns);
    var file = try writeNumbers(columns[0..2], .{ .dictionary = .auto, .columns = &.{ .{ .path = "distinct", .dictionary = true }, .{ .path = "few", .dictionary = false } } });
    defer file.deinit();
    var reader = try zparq.openBuffer(gpa, file.written(), .{});
    defer reader.deinit();
    const chunks = reader.metadata.row_groups[0].columns;
    try std.testing.expect(chunks[0].dictionary_page_offset != null and chunks[1].dictionary_page_offset == null);
}

test "[unit] - [auto dictionary]: the other form is the encoding that the column has without one" {
    const columns = try gpa.create([4][rows]i64);
    defer gpa.destroy(columns);
    numbers(columns);
    // Numbers that come four times each: a dictionary is a third of PLAIN, and the differences
    // of DELTA_BINARY_PACKED take a bit. Those of 100 random numbers take 64.
    for (&columns[0], 0..) |*value, i| value.* = @intCast(i / 4);
    for ([_]zparq.writer.IntegerEncoding{ .plain, .delta_binary_packed }, [_][2]bool{ .{ true, true }, .{ false, true } }) |encoding, dictionaries| {
        var file = try writeNumbers(columns[0..2], .{ .compression = .uncompressed, .encodings = .{ .integer = encoding } });
        defer file.deinit();
        var reader = try zparq.openBuffer(gpa, file.written(), .{});
        defer reader.deinit();
        for (dictionaries, columns[0..2], reader.metadata.row_groups[0].columns, 0..) |dictionary, *values, chunk, column| {
            try std.testing.expectEqual(dictionary, chunk.dictionary_page_offset != null);
            try std.testing.expectEqual(!dictionary, chunk.encodings.has(.delta_binary_packed));
            var actual = try reader.readColumn(gpa, 0, column, .{});
            defer actual.deinit(gpa);
            try support.expectValues(i64, values, try actual.values(i64));
        }
    }
}

test "[unit] - [auto dictionary]: pages do not wait for a dictionary that the chunk does without" {
    const columns = try gpa.create([4][rows]i64);
    defer gpa.destroy(columns);
    numbers(columns);
    for ([_]zparq.writer.DictionaryPolicy{ .all, .auto }, [_]bool{ true, false }) |policy, waits| {
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "distinct", .physical_type = .int64, .nullable = false }}, .{ .compression = .uncompressed, .dictionary = policy });
        defer writer.deinit();
        try writer.beginRowGroup(rows);
        var batch: zparq.ColumnChunk = .{ .physical_type = .int64, .len = rows, .value_count = rows, .row_count = rows };
        defer batch.deinit(gpa);
        try batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&columns[0]));
        try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = rows });
        try std.testing.expectEqual(waits, output.written().len < 8 * rows);
        try writer.endColumn();
        try writer.finish();
    }
}

/// Writes two pages of `distinct` texts into two columns of one row group, whose chunks are
/// open together.
fn writeTexts(allocator: std.mem.Allocator, distinct: usize) !void {
    var batch: zparq.ColumnChunk = .{ .physical_type = .byte_array, .len = 600, .value_count = 600, .row_count = 600 };
    defer batch.deinit(gpa);
    try batch.offsets.append(gpa, 0);
    for (0..600) |i| {
        try batch.bytes.print(gpa, "text {d}", .{i % distinct});
        try batch.offsets.append(gpa, @intCast(batch.bytes.items.len));
    }
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const fields = [_]zparq.writer.Field{ .{ .name = "a", .physical_type = .byte_array, .nullable = false }, .{ .name = "b", .physical_type = .byte_array, .nullable = false } };
    var writer = try zparq.writer.BufferedWriter.init(allocator, &output.writer, &fields, .{ .writer = .{ .dictionary = .auto, .compression = .snappy, .max_page_rows = 300 } });
    defer writer.deinit();
    const view: zparq.ColumnView = .{ .batch = &batch, .offset = 0, .len = 600 };
    try writer.writeBatch(&.{ view, view });
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    for (0..2) |column| {
        var actual = try reader.readColumn(gpa, 0, column, .{});
        defer actual.deinit(gpa);
        for (0..600) |i| try std.testing.expectEqualStrings(batch.byteArray(i), actual.byteArray(i));
    }
}

test "[failure] - [auto dictionary]: frees partial state on allocation failure" {
    // All distinct: the chunks do without a dictionary. Of 40 texts, they keep it.
    for ([_]usize{ 600, 40 }) |distinct| try std.testing.checkAllAllocationFailures(gpa, writeTexts, .{distinct});
}
