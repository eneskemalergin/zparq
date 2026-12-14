//! What a caller decides about a written file beside its rows.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

const Writer = zparq.writer.Writer;
const Options = zparq.writer.WriterOptions;

/// Two required flat columns of `rows` rows: `id` counts up, and `half` is half of it.
const Pair = struct {
    id: zparq.ColumnChunk,
    half: zparq.ColumnChunk,

    const fields = [_]zparq.writer.Field{
        .{ .name = "id", .physical_type = .int64, .nullable = false },
        .{ .name = "half", .physical_type = .double, .nullable = false },
    };

    fn init(rows: usize) !Pair {
        var pair: Pair = .{ .id = .{ .physical_type = .int64 }, .half = .{ .physical_type = .double } };
        errdefer pair.deinit();
        for (0..rows) |i| {
            try pair.id.value_bytes.appendSlice(gpa, std.mem.asBytes(&@as(i64, @intCast(i))));
            try pair.half.value_bytes.appendSlice(gpa, std.mem.asBytes(&(@as(f64, @floatFromInt(i)) / 2)));
        }
        for ([_]*zparq.ColumnChunk{ &pair.id, &pair.half }) |batch| {
            batch.len = rows;
            batch.value_count = rows;
            batch.row_count = rows;
        }
        return pair;
    }

    fn deinit(pair: *Pair) void {
        pair.id.deinit(gpa);
        pair.half.deinit(gpa);
    }

    fn views(pair: *const Pair) [2]zparq.ColumnView {
        return .{ .{ .batch = &pair.id, .offset = 0, .len = pair.id.len }, .{ .batch = &pair.half, .offset = 0, .len = pair.half.len } };
    }
};

fn expectPairs(expected: []const zparq.metadata.KeyValue, bytes: []const u8) !void {
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    const actual = reader.metadata.key_value_metadata;
    try std.testing.expectEqual(expected.len, actual.len);
    for (expected, actual) |want, got| {
        try std.testing.expectEqualStrings(want.key, got.key);
        try std.testing.expectEqual(want.value == null, got.value == null);
        if (want.value) |value| try std.testing.expectEqualStrings(value, got.value.?);
    }
}

test "[unit] - [writer metadata]: pairs are written in the order they were first set, with their last value" {
    var pair = try Pair.init(3);
    defer pair.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(gpa, &output.writer, &Pair.fields, .{});
    defer writer.deinit();
    // The text is copied, so the caller's buffer may change afterwards.
    var text = "one".*;
    try writer.setKeyValue("first", &text);
    text = "???".*;
    try writer.setKeyValue("alone", null);
    try writer.beginRowGroup(3);
    try writer.setKeyValue("é", "");
    for (pair.views()) |view| {
        try writer.appendColumn(view);
        try writer.endColumn();
    }
    try writer.setKeyValue("rows", "3");
    try writer.setKeyValue("alone", "no more");
    try writer.setKeyValue("rows", null);
    try writer.finish();
    try expectPairs(&.{
        .{ .key = "first", .value = "one" },
        .{ .key = "alone", .value = "no more" },
        .{ .key = "é", .value = "" },
        .{ .key = "rows", .value = null },
    }, output.written());
    try std.testing.expectError(error.InvalidState, writer.setKeyValue("late", "x"));
}

test "[unit] - [writer metadata]: a new value takes the place of the one before it in memory" {
    var counting = std.testing.FailingAllocator.init(gpa, .{});
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(counting.allocator(), &output.writer, &Pair.fields, .{});
    defer writer.deinit();
    try writer.setKeyValue("rows", comptime support.repeat("1", 1000));
    const held = counting.allocated_bytes - counting.freed_bytes;
    for (0..100) |_| try writer.setKeyValue("rows", comptime support.repeat("2", 1000));
    try std.testing.expectEqual(held, counting.allocated_bytes - counting.freed_bytes);
}

test "[failure] - [writer metadata]: text that is not UTF-8 and text past the footer limit are refused" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(gpa, &output.writer, &Pair.fields, .{ .max_footer_bytes = 2048 });
    defer writer.deinit();
    try std.testing.expectError(error.InvalidOptions, writer.setKeyValue("k", "\xff"));
    try std.testing.expectError(error.InvalidOptions, writer.setKeyValue("\xc3", "v"));
    try std.testing.expectError(error.FooterTooLarge, writer.setKeyValue("k", comptime support.repeat("v", 2048)));
    // A refused pair leaves the writer usable, and pairs that fit one by one count together.
    try writer.setKeyValue("k", comptime support.repeat("v", 1200));
    try writer.setKeyValue("l", comptime support.repeat("v", 1200));
    try std.testing.expectError(error.FooterTooLarge, writer.finish());
}

fn metadataOnce(allocator: std.mem.Allocator) !void {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(allocator, &output.writer, &Pair.fields, .{ .columns = &.{.{ .path = "id", .encoding = .delta_binary_packed }} });
    defer writer.deinit();
    for ([_][]const u8{ "a", "b", "a", "c" }) |key| try writer.setKeyValue(key, "value");
    try writer.finish();
}

test "[failure] - [writer metadata]: an allocation failure at any point leaks nothing" {
    try std.testing.checkAllAllocationFailures(gpa, metadataOnce, .{});
}

test "[integration] - [writer metadata]: the buffered and the record writer pass pairs on" {
    var pair = try Pair.init(5);
    defer pair.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    {
        var writer = try zparq.writer.BufferedWriter.init(gpa, &output.writer, &Pair.fields, .{});
        defer writer.deinit();
        try writer.writeBatch(&pair.views());
        try writer.setKeyValue("k", "buffered");
        try writer.finish();
        try std.testing.expectError(error.InvalidState, writer.setKeyValue("k", "late"));
    }
    try expectPairs(&.{.{ .key = "k", .value = "buffered" }}, output.written());

    var source = try zparq.openBuffer(gpa, output.written(), .{});
    defer source.deinit();
    var records = try zparq.RecordBatchReader.init(gpa, &source, .{});
    defer records.deinit();
    var schema = try records.arrowSchema();
    defer if (schema.release) |release| release(&schema);
    var copy: std.Io.Writer.Allocating = .init(gpa);
    defer copy.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &copy.writer, &schema, .{});
    defer writer.deinit();
    while (try records.nextArray()) |next| {
        var array = next;
        defer if (array.release) |release| release(&array);
        try writer.writeArray(&array);
    }
    try writer.setKeyValue("k", "records");
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.setKeyValue("k", "late"));
    try expectPairs(&.{.{ .key = "k", .value = "records" }}, copy.written());
}

test "[unit] - [writer order]: each row group declares the sorting columns" {
    var pair = try Pair.init(4);
    defer pair.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const order = [_]zparq.metadata.SortingColumn{ .{ .column = 1, .descending = true, .nulls_first = true }, .{ .column = 0 } };
    var writer = try Writer.init(gpa, &output.writer, &Pair.fields, .{ .sorting_columns = &order });
    defer writer.deinit();
    for (0..2) |_| try writer.writeBatch(&pair.views());
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 2), reader.metadata.row_groups.len);
    for (reader.metadata.row_groups) |group| try std.testing.expectEqualSlices(zparq.metadata.SortingColumn, &order, group.sorting_columns);
    try std.testing.expectError(error.InvalidOptions, Writer.init(gpa, &output.writer, &Pair.fields, .{ .sorting_columns = &.{.{ .column = 2 }} }));
}

test "[unit] - [writer columns]: a column's own encoding is used, with its dictionary only when asked for" {
    var pair = try Pair.init(40);
    defer pair.deinit();
    const Case = struct { columns: []const zparq.writer.ColumnOptions, id: []const zparq.Encoding, half: []const zparq.Encoding };
    const cases = [_]Case{
        // The file asks for dictionaries everywhere.
        .{ .columns = &.{}, .id = &.{.rle_dictionary}, .half = &.{.rle_dictionary} },
        .{ .columns = &.{.{ .path = "id", .encoding = .delta_binary_packed }}, .id = &.{.delta_binary_packed}, .half = &.{.rle_dictionary} },
        .{ .columns = &.{ .{ .path = "half", .encoding = .byte_stream_split }, .{ .path = "id", .dictionary = false } }, .id = &.{.plain}, .half = &.{.byte_stream_split} },
        // The dictionary's bound is passed by the first page of eight values.
        .{ .columns = &.{.{ .path = "id", .encoding = .delta_binary_packed, .dictionary = true }}, .id = &.{ .rle_dictionary, .delta_binary_packed }, .half = &.{.rle_dictionary} },
    };
    for (cases) |case| {
        for ([_]bool{ false, true }) |coalesce| {
            var output: std.Io.Writer.Allocating = .init(gpa);
            defer output.deinit();
            var writer = try Writer.init(gpa, &output.writer, &Pair.fields, .{ .dictionary = .all, .max_dictionary_page_bytes = if (case.id.len == 2) 32 else 4096, .max_page_rows = 8, .columns = case.columns, .coalesce_pages = coalesce });
            defer writer.deinit();
            try writer.writeBatch(&pair.views());
            try writer.finish();
            var reader = try zparq.openBuffer(gpa, output.written(), .{});
            defer reader.deinit();
            const chunks = reader.metadata.row_groups[0].columns;
            for ([_][]const zparq.Encoding{ case.id, case.half }, 0..) |encodings, column| {
                for (encodings) |encoding| try std.testing.expect(chunks[column].encodings.has(encoding));
                if (encodings[0] != .rle_dictionary) try std.testing.expect(!chunks[column].encodings.has(.rle_dictionary));
            }
            for ([_]*const zparq.ColumnChunk{ &pair.id, &pair.half }, 0..) |expected, column| {
                var actual = try reader.readColumn(gpa, 0, column, .{});
                defer actual.deinit(gpa);
                try support.expectSameBatch(expected, &actual);
            }
        }
    }
}

/// Writes `pair` in pages of 1,000 rows without dictionaries.
fn writePair(pair: *const Pair, options: Options) !std.Io.Writer.Allocating {
    var output: std.Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    var given = options;
    given.dictionary = .off;
    given.max_page_rows = 1000;
    var writer = try Writer.init(gpa, &output.writer, &Pair.fields, given);
    defer writer.deinit();
    try writer.writeBatch(&pair.views());
    try writer.finish();
    return output;
}

test "[unit] - [writer columns]: a column is compressed with its own codec" {
    var pair = try Pair.init(3000);
    defer pair.deinit();
    const Codec = zparq.Codec;
    const Case = struct { file: Codec, columns: []const zparq.writer.ColumnOptions, codecs: [2]Codec };
    for ([_]Case{
        .{ .file = .zstd, .columns = &.{.{ .path = "half", .compression = .uncompressed }}, .codecs = .{ .zstd, .uncompressed } },
        .{ .file = .uncompressed, .columns = &.{.{ .path = "half", .compression = .lz4_raw, .encoding = .byte_stream_split }}, .codecs = .{ .uncompressed, .lz4_raw } },
        .{ .file = .brotli, .columns = &.{ .{ .path = "half", .compression = .gzip }, .{ .path = "id", .compression = .snappy, .dictionary = true } }, .codecs = .{ .snappy, .gzip } },
    }) |case| {
        for ([_]zparq.writer.PageVersion{ .v1, .v2 }) |version| {
            var file = try writePair(&pair, .{ .compression = case.file, .columns = case.columns, .page_version = version });
            defer file.deinit();
            var reader = try zparq.openBuffer(gpa, file.written(), .{});
            defer reader.deinit();
            for (reader.metadata.row_groups[0].columns, case.codecs, [_]*const zparq.ColumnChunk{ &pair.id, &pair.half }, 0..) |chunk, codec, expected, column| {
                try std.testing.expectEqual(codec, chunk.codec);
                if (codec == .uncompressed) try std.testing.expectEqual(chunk.total_uncompressed_size, chunk.total_compressed_size);
                var actual = try reader.readColumn(gpa, 0, column, .{});
                defer actual.deinit(gpa);
                try support.expectSameBatch(expected, &actual);
            }
        }
    }
}

/// What the two columns of `pair` take in the file.
fn chunkSizes(pair: *const Pair, options: Options) ![2]i64 {
    var file = try writePair(pair, options);
    defer file.deinit();
    var reader = try zparq.openBuffer(gpa, file.written(), .{});
    defer reader.deinit();
    const chunks = reader.metadata.row_groups[0].columns;
    return .{ chunks[0].total_compressed_size, chunks[1].total_compressed_size };
}

test "[unit] - [writer columns]: a column's level is its own, the file's, or the default of the codec it names" {
    var pair = try Pair.init(3000);
    defer pair.deinit();
    const low = try chunkSizes(&pair, .{ .compression_level = 1 });
    const usual = try chunkSizes(&pair, .{});
    const high = try chunkSizes(&pair, .{ .compression_level = 19 });
    // The levels tell the files apart.
    for (0..2) |column| try std.testing.expect(high[column] < usual[column] and usual[column] != low[column]);
    for ([_]struct { level: ?i32, column: zparq.writer.ColumnOptions, expected: [2]i64 }{
        .{ .level = 1, .column = .{ .path = "id", .compression_level = 19 }, .expected = .{ high[0], low[1] } },
        .{ .level = 19, .column = .{ .path = "id", .encoding = .plain }, .expected = high },
        .{ .level = 19, .column = .{ .path = "id", .compression = .zstd }, .expected = .{ usual[0], high[1] } },
        .{ .level = null, .column = .{ .path = "half", .compression = .zstd, .compression_level = 1 }, .expected = .{ usual[0], low[1] } },
    }) |case| try std.testing.expectEqual(case.expected, try chunkSizes(&pair, .{ .compression_level = case.level, .columns = &.{case.column} }));
}

test "[failure] - [writer columns]: settings that name no column or do not fit its type are refused" {
    const fields = [_]zparq.writer.Field{
        .{ .name = "n", .physical_type = .int32 },
        .{ .name = "s", .physical_type = .byte_array },
        .{ .name = "b", .physical_type = .boolean },
    };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const refused = [_][]const zparq.writer.ColumnOptions{
        &.{.{ .path = "missing", .encoding = .plain }},
        &.{.{ .path = "n.x" }},
        &.{ .{ .path = "n", .encoding = .plain }, .{ .path = "n", .dictionary = true } },
        &.{.{ .path = "n", .encoding = .delta_byte_array }},
        &.{.{ .path = "n", .encoding = .rle }},
        &.{.{ .path = "n", .encoding = .rle_dictionary }},
        &.{.{ .path = "s", .encoding = .byte_stream_split }},
        &.{.{ .path = "b", .encoding = .delta_binary_packed }},
        &.{.{ .path = "b", .dictionary = true }},
    };
    for (refused) |columns| try std.testing.expectError(error.InvalidOptions, Writer.init(gpa, &output.writer, &fields, .{ .columns = columns }));
    // A level that the codec does not have, a codec that has none, and one that is not written.
    try std.testing.expectError(error.InvalidOptions, Writer.init(gpa, &output.writer, &fields, .{ .columns = &.{.{ .path = "n", .compression_level = 23 }} }));
    try std.testing.expectError(error.InvalidOptions, Writer.init(gpa, &output.writer, &fields, .{ .columns = &.{.{ .path = "n", .compression = .brotli, .compression_level = 12 }} }));
    try std.testing.expectError(error.InvalidOptions, Writer.init(gpa, &output.writer, &fields, .{ .columns = &.{.{ .path = "n", .compression = .snappy, .compression_level = 1 }} }));
    try std.testing.expectError(error.InvalidOptions, Writer.init(gpa, &output.writer, &fields, .{ .compression = .uncompressed, .columns = &.{.{ .path = "n", .compression_level = 3 }} }));
    try std.testing.expectError(error.UnsupportedCompression, Writer.init(gpa, &output.writer, &fields, .{ .columns = &.{.{ .path = "n", .compression = .lzo }} }));
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
    var writer = try Writer.init(gpa, &output.writer, &fields, .{ .columns = &.{ .{ .path = "b", .encoding = .rle, .dictionary = false }, .{ .path = "s", .encoding = .delta_byte_array } } });
    writer.deinit();
}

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
        var writer = try Writer.initSchema(gpa, &output.writer, &list_schema, .{ .max_page_rows = 4, .page_version = .v2, .page_index = indexed, .dictionary = .off });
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

test "[edge] - [writer pages]: a value that fills a page to its last byte fits, inside a long row too" {
    const schema = [_]zparq.metadata.SchemaNode{ list_schema[0], list_schema[1], list_schema[2], .{ .name = "element", .repetition = .optional, .physical_type = .byte_array } };
    // A page of 64 bytes has eight for its two level sections, and an entry takes six for its
    // levels and four for its length, which leaves 46.
    for ([_]usize{ 46, 47 }) |longest| {
        var batch: zparq.ColumnChunk = .{ .physical_type = .byte_array, .max_definition_level = 3, .max_repetition_level = 1, .element_definition_level = 2 };
        defer batch.deinit(gpa);
        try batch.offsets.append(gpa, 0);
        for ([_]usize{ 30, longest }, 0..) |length, i| {
            try batch.rep_levels.append(gpa, @intFromBool(i > 0));
            try batch.def_levels.append(gpa, 3);
            try batch.bytes.appendNTimes(gpa, 'x', length);
            try batch.offsets.append(gpa, @intCast(batch.bytes.items.len));
        }
        batch.len = 2;
        batch.value_count = 2;
        batch.row_count = 1;
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try Writer.initSchema(gpa, &output.writer, &schema, .{ .max_page_bytes = 64, .dictionary = .off });
        defer writer.deinit();
        try writer.beginRowGroup(1);
        if (longest == 47) {
            try std.testing.expectError(error.PageTooLarge, writer.appendLeaf(&batch));
            continue;
        }
        try writer.appendLeaf(&batch);
        try writer.endColumn();
        try writer.finish();
        var reader = try zparq.openBuffer(gpa, output.written(), .{});
        defer reader.deinit();
        var read = try reader.readColumn(gpa, 0, 0, .{});
        defer read.deinit(gpa);
        try std.testing.expectEqualStrings(batch.byteArray(1), read.byteArray(1));
    }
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
