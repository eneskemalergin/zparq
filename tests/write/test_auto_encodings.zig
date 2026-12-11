//! The value encodings `auto`: a column chunk has the encoding of its type that makes it smallest.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");

const gpa = std.testing.allocator;
const Options = zparq.writer.WriterOptions;
const Encoding = zparq.Encoding;
const rows = 3000;
const page_rows = 1000;

/// Columns of `rows` required values, each named after the encoding that suits it.
const Table = struct {
    columns: [fields.len]zparq.ColumnChunk,

    const fields = [_]zparq.writer.Field{
        .{ .name = "rising", .physical_type = .int64, .nullable = false },
        .{ .name = "random", .physical_type = .int64, .nullable = false },
        .{ .name = "drawn", .physical_type = .int64, .nullable = false },
        .{ .name = "measured", .physical_type = .double, .nullable = false },
        .{ .name = "sorted", .physical_type = .byte_array, .nullable = false },
        .{ .name = "words", .physical_type = .byte_array, .nullable = false },
        .{ .name = "keys", .physical_type = .fixed_len_byte_array, .type_length = 16, .nullable = false },
        .{ .name = "runs", .physical_type = .boolean, .nullable = false },
        .{ .name = "coins", .physical_type = .boolean, .nullable = false },
    };
    /// What `auto` chooses without a dictionary, and with the dictionary policy `auto`.
    const chosen = [fields.len]Encoding{ .delta_binary_packed, .plain, .plain, .byte_stream_split, .delta_byte_array, .delta_length_byte_array, .delta_byte_array, .rle, .plain };
    const with_dictionaries = blk: {
        var encodings = chosen;
        encodings[2] = .rle_dictionary;
        break :blk encodings;
    };

    fn init(count: usize) !Table {
        var table: Table = .{ .columns = undefined };
        for (&table.columns, fields) |*column, field| column.* = .{ .physical_type = field.physical_type, .type_length = field.type_length, .len = count, .value_count = count, .row_count = count };
        errdefer table.deinit();
        var prng = std.Random.DefaultPrng.init(1);
        const random = prng.random();
        for (table.columns[4..6]) |*column| try column.offsets.append(gpa, 0);
        var time: i64 = 1_700_000_000_000;
        for (0..count) |i| {
            time += random.intRangeAtMost(i64, 900, 1100);
            const c = &table.columns;
            try c[0].value_bytes.appendSlice(gpa, std.mem.asBytes(&time));
            try c[1].value_bytes.appendSlice(gpa, std.mem.asBytes(&random.int(i64)));
            try c[2].value_bytes.appendSlice(gpa, std.mem.asBytes(&(@as(i64, 1) << random.uintLessThan(u6, 60))));
            try c[3].value_bytes.appendSlice(gpa, std.mem.asBytes(&(400 + random.float(f64))));
            try c[4].bytes.print(gpa, "sample/run-{d:0>7}/scan-{d:0>7}", .{ i / 100, i });
            for (0..random.intRangeAtMost(usize, 4, 12)) |_| try c[5].bytes.append(gpa, random.int(u7));
            for (c[4..6]) |*column| try column.offsets.append(gpa, @intCast(column.bytes.items.len));
            var key: [16]u8 = undefined;
            std.mem.writeInt(u128, &key, 1 << 90 | @as(u128, i) << 24 | random.int(u24), .big);
            try c[6].value_bytes.appendSlice(gpa, &key);
            for (c[7..9], [_]bool{ i / 500 % 2 == 0, random.boolean() }) |*column, value| {
                if (i % 8 == 0) try column.value_bytes.append(gpa, 0);
                column.value_bytes.items[i / 8] |= @as(u8, @intFromBool(value)) << @intCast(i % 8);
            }
        }
        return table;
    }

    fn deinit(table: *Table) void {
        for (&table.columns) |*column| column.deinit(gpa);
    }

    fn write(table: *const Table, allocator: std.mem.Allocator, options: Options) !std.Io.Writer.Allocating {
        var output: std.Io.Writer.Allocating = .init(gpa);
        errdefer output.deinit();
        var writer = try zparq.writer.Writer.init(allocator, &output.writer, &fields, options);
        defer writer.deinit();
        var views: [fields.len]zparq.ColumnView = undefined;
        for (&views, &table.columns) |*view, *column| view.* = .{ .batch = column, .offset = 0, .len = column.len };
        try writer.writeBatch(&views);
        try writer.finish();
        return output;
    }

    /// Checks the values of a file and which encodings its chunks have.
    fn expectFile(table: *const Table, bytes: []const u8, encodings: []const Encoding) !void {
        var reader = try zparq.openBuffer(gpa, bytes, .{});
        defer reader.deinit();
        for (&table.columns, encodings, reader.metadata.row_groups[0].columns, 0..) |*expected, encoding, chunk, column| {
            for ([_]Encoding{ .rle_dictionary, .delta_binary_packed, .delta_length_byte_array, .delta_byte_array, .byte_stream_split }) |other| {
                errdefer std.debug.print("{s}: {t} is expected, and {t} is there: {}\n", .{ fields[column].name, encoding, other, chunk.encodings.has(other) });
                try std.testing.expectEqual(encoding == other, chunk.encodings.has(other));
            }
            var actual = try reader.readColumn(gpa, 0, column, .{});
            defer actual.deinit(gpa);
            try support.expectSameBatch(expected, &actual);
        }
    }
};

test "[unit] - [auto encodings]: a chunk has the encoding that suits its values, whatever the codec" {
    var table = try Table.init(rows);
    defer table.deinit();
    for ([_]zparq.Codec{ .lz4_raw, .zstd }, [_]zparq.writer.PageVersion{ .v1, .v2 }) |codec, version| {
        var file = try table.write(gpa, .{ .compression = codec, .page_version = version, .encodings = .auto, .max_page_rows = page_rows });
        defer file.deinit();
        try table.expectFile(file.written(), &Table.with_dictionaries);
        var without = try table.write(gpa, .{ .compression = codec, .page_version = version, .encodings = .auto, .max_page_rows = page_rows, .dictionary = .off });
        defer without.deinit();
        try table.expectFile(without.written(), &Table.chosen);
    }
    // Without a codec, BYTE_STREAM_SPLIT saves nothing.
    var file = try table.write(gpa, .{ .compression = .uncompressed, .encodings = .auto, .max_page_rows = page_rows });
    defer file.deinit();
    var expected = Table.with_dictionaries;
    expected[3] = .plain;
    try table.expectFile(file.written(), &expected);
}

test "[unit] - [auto encodings]: only the types that are asked for are tried" {
    var table = try Table.init(rows);
    defer table.deinit();
    var file = try table.write(gpa, .{ .dictionary = .off, .max_page_rows = page_rows, .encodings = .{ .integer = .auto, .float = .byte_stream_split }, .columns = &.{.{ .path = "keys", .encoding = .byte_stream_split }} });
    defer file.deinit();
    try table.expectFile(file.written(), &.{ .delta_binary_packed, .plain, .plain, .byte_stream_split, .plain, .plain, .byte_stream_split, .plain, .plain });
    // A column that names PLAIN keeps it.
    var named = try table.write(gpa, .{ .dictionary = .off, .max_page_rows = page_rows, .encodings = .auto, .columns = &.{ .{ .path = "rising", .encoding = .plain }, .{ .path = "runs", .encoding = .plain } } });
    defer named.deinit();
    var expected = Table.chosen;
    expected[0] = .plain;
    expected[7] = .plain;
    try table.expectFile(named.written(), &expected);
}

test "[unit] - [auto encodings]: the page after a dictionary's end settles the encoding" {
    // One page of values from 100, and then rising ones.
    var values: zparq.ColumnChunk = .{ .physical_type = .int64, .len = rows, .value_count = rows, .row_count = rows };
    defer values.deinit(gpa);
    var prng = std.Random.DefaultPrng.init(2);
    for (0..rows) |i| {
        const value: i64 = if (i < page_rows) @as(i64, prng.random().uintLessThan(u32, 100)) * 1_000_003 else @intCast(i * 1000 + prng.random().uintLessThan(usize, 300));
        try values.value_bytes.appendSlice(gpa, std.mem.asBytes(&value));
    }
    for ([_]zparq.writer.DictionaryPolicy{ .auto, .all }) |policy| {
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int64, .nullable = false }}, .{ .dictionary = policy, .max_dictionary_page_bytes = 4000, .max_page_rows = page_rows, .encodings = .auto });
        defer writer.deinit();
        try writer.writeBatch(&.{.{ .batch = &values, .offset = 0, .len = rows }});
        try writer.finish();
        var reader = try zparq.openBuffer(gpa, output.written(), .{});
        defer reader.deinit();
        const encodings = reader.metadata.row_groups[0].columns[0].encodings;
        try std.testing.expect(encodings.has(.rle_dictionary) and encodings.has(.delta_binary_packed));
        var actual = try reader.readColumn(gpa, 0, 0, .{});
        defer actual.deinit(gpa);
        try support.expectSameBatch(&values, &actual);
    }
}

test "[edge] - [auto encodings]: small pages are PLAIN until one tells enough, or the chunk ends" {
    // A chunk of one page is tried whatever its size.
    var small = try Table.init(120);
    defer small.deinit();
    for ([_]usize{ 1000, 50 }) |few| {
        var file = try small.write(gpa, .{ .compression = .uncompressed, .dictionary = .off, .encodings = .auto, .max_page_rows = few });
        defer file.deinit();
        var expected = Table.chosen;
        expected[3] = .plain;
        try small.expectFile(file.written(), &expected);
        var fixed = try small.write(gpa, .{ .compression = .uncompressed, .dictionary = .off, .max_page_rows = few });
        defer fixed.deinit();
        try std.testing.expect(file.written().len < fixed.written().len);
    }
    // Rows without a value have nothing to try.
    var nulls: zparq.ColumnChunk = .{ .physical_type = .int64, .max_definition_level = 1, .len = 300, .value_count = 300, .row_count = 300, .null_slots = 300, .null_entries = 300 };
    defer nulls.deinit(gpa);
    try nulls.value_bytes.appendNTimes(gpa, 0, 300 * 8);
    try nulls.validity_bits.appendNTimes(gpa, 0, 38);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int64 }}, .{ .encodings = .auto });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &nulls, .offset = 0, .len = 300 }});
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    var actual = try reader.readColumn(gpa, 0, 0, .{});
    defer actual.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 300), actual.null_slots);
    try std.testing.expect(!reader.metadata.row_groups[0].columns[0].encodings.has(.delta_binary_packed));
}

const Kind = enum { random, drawn, rising };

/// Writes an INT64 column of ten row groups with 1,000 rows each, the first of one kind of
/// values and the others of another. Gives which groups have a dictionary, and which are
/// DELTA_BINARY_PACKED.
fn writeGroups(comptime buffered: bool, first: Kind, others: Kind) !struct { dictionaries: [10]bool, deltas: [10]bool } {
    const count = 1000;
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const field: []const zparq.writer.Field = &.{.{ .name = "x", .physical_type = .int64, .nullable = false }};
    const options: Options = .{ .encodings = .auto };
    var writer = if (buffered) try zparq.writer.BufferedWriter.init(gpa, &output.writer, field, .{ .writer = options, .max_group_rows = count }) else try zparq.writer.Writer.init(gpa, &output.writer, field, options);
    defer writer.deinit();
    var prng = std.Random.DefaultPrng.init(3);
    const random = prng.random();
    var expected: std.ArrayList(i64) = .empty;
    defer expected.deinit(gpa);
    for (0..10) |group| {
        for (0..count) |i| try expected.append(gpa, switch (if (group == 0) first else others) {
            .random => random.int(i64),
            .drawn => @as(i64, random.uintLessThan(u8, 20)) * 0x123456789abcd,
            .rising => @intCast(1_000_000 * i + random.uintLessThan(usize, 1000)),
        });
        var batch: zparq.ColumnChunk = .{ .physical_type = .int64, .len = count, .value_count = count, .row_count = count };
        defer batch.deinit(gpa);
        try batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(expected.items[expected.items.len - count ..]));
        try writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = count }});
    }
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    var dictionaries: [10]bool = undefined;
    var deltas: [10]bool = undefined;
    try std.testing.expectEqual(dictionaries.len, reader.metadata.row_groups.len);
    for (reader.metadata.row_groups, &dictionaries, &deltas, 0..) |group, *dictionary, *delta, i| {
        dictionary.* = group.columns[0].dictionary_page_offset != null;
        delta.* = group.columns[0].encodings.has(.delta_binary_packed);
        var actual = try reader.readColumn(gpa, i, 0, .{});
        defer actual.deinit(gpa);
        try support.expectValues(i64, expected.items[i * count ..][0..count], try actual.values(i64));
    }
    return .{ .dictionaries = dictionaries, .deltas = deltas };
}

test "[unit] - [auto encodings]: seven row groups go by what one before them showed" {
    const none: [10]bool = @splat(false);
    const late = @as([8]bool, @splat(false)) ++ @as([2]bool, @splat(true));
    inline for (.{ false, true }) |buffered| {
        // Values that follow random ones get their encoding or their dictionary late.
        const rising = try writeGroups(buffered, .random, .rising);
        try std.testing.expectEqual(none, rising.dictionaries);
        try std.testing.expectEqual(late, rising.deltas);
        const drawn = try writeGroups(buffered, .random, .drawn);
        try std.testing.expectEqual(late, drawn.dictionaries);
        try std.testing.expectEqual(none, drawn.deltas);
        // A dictionary ends as soon as most values of a page are new.
        const random = try writeGroups(buffered, .drawn, .random);
        try std.testing.expectEqual(@as([1]bool, @splat(true)) ++ @as([9]bool, @splat(false)), random.dictionaries);
    }
}

fn writeColumn(allocator: std.mem.Allocator, field: *const zparq.writer.Field, column: *const zparq.ColumnChunk) !void {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.init(allocator, &output.writer, field[0..1], .{ .compression = .snappy, .encodings = .auto, .max_page_rows = 260 });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = column, .offset = 0, .len = column.len }});
    try writer.finish();
}

test "[failure] - [auto encodings]: frees partial state on allocation failure" {
    var table = try Table.init(280);
    defer table.deinit();
    for (&Table.fields, &table.columns) |*field, *column| try std.testing.checkAllAllocationFailures(gpa, writeColumn, .{ field, column });
}
