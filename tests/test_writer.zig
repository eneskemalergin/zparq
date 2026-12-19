//! Files made by `Writer` and `BufferedWriter`: pages, row groups, statistics, and schemas, input
//! that is refused, failures of the sink or the allocator, what a caller decides about the layout
//! of a file, and the encodings and dictionaries that `auto` chooses.
//!
//! A `File` is written, opened again, and compared with the columns that it was made from, so a
//! test says only what else has to hold. In a sweep of allocation failures only the writer has the
//! failing allocator. One test states the bytes of a whole file, so the layout of pages and footer
//! cannot change unnoticed. The columns of the table for the encodings are named after what suits
//! their values. For the dictionaries, the same rows are written with one, without, and by the
//! policy, and the sizes are compared.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("support.zig");

const Allocating = std.Io.Writer.Allocating;
const BufferedOptions = zparq.writer.BufferedWriterOptions;
const BufferedWriter = zparq.writer.BufferedWriter;
const Codec = zparq.Codec;
const ColumnChunk = zparq.ColumnChunk;
const ColumnOptions = zparq.writer.ColumnOptions;
const Discarding = std.Io.Writer.Discarding;
const Encoding = zparq.Encoding;
const Field = zparq.writer.Field;
const KeyValue = zparq.metadata.KeyValue;
const LogicalType = zparq.LogicalType;
const Node = zparq.metadata.SchemaNode;
const Options = zparq.writer.WriterOptions;
const PageVersion = zparq.writer.PageVersion;
const Policy = zparq.writer.DictionaryPolicy;
const Table = support.Table;
const Writer = zparq.writer.Writer;
const columnOf = support.columnOf;
const gpa = std.testing.allocator;
const whole = support.whole;
const writeLeaves = support.writeLeaves;

const File = struct {
    bytes: []u8,
    reader: zparq.Reader,

    fn open(output: *Allocating) !File {
        const bytes = try output.toOwnedSlice();
        errdefer gpa.free(bytes);
        return .{ .bytes = bytes, .reader = try zparq.openBuffer(gpa, bytes, .{}) };
    }

    fn from(comptime write: anytype, arguments: anytype) !File {
        var output: Allocating = .init(gpa);
        defer output.deinit();
        try @call(.auto, write, .{ gpa, &output.writer } ++ arguments);
        return open(&output);
    }

    fn holding(options: Options, table: Table) !File {
        var file = try from(Table.write, .{ table, options, Table.one_group });
        errdefer file.deinit();
        try file.expect(table.columns);
        return file;
    }

    fn of(options: Options, values: anytype) !File {
        var arena: std.heap.ArenaAllocator = .init(gpa);
        defer arena.deinit();
        return holding(options, try .of(arena.allocator(), values));
    }

    fn annotated(options: Options, annotations: []const ?LogicalType, values: anytype) !File {
        var arena: std.heap.ArenaAllocator = .init(gpa);
        defer arena.deinit();
        const table: Table = try .of(arena.allocator(), values);
        const schema = try arena.allocator().alloc(Node, annotations.len + 1);
        schema[0] = .{ .name = "schema", .num_children = @intCast(annotations.len) };
        for (schema[1..], table.fields, annotations) |*node, field, annotation| node.* = .{
            .name = field.name,
            .physical_type = field.physical_type,
            .type_length = if (field.type_length > 0) @intCast(field.type_length) else null,
            .repetition = if (field.nullable) .optional else .required,
            .logical_type = annotation,
        };
        var file = try from(writeLeaves, .{ @as([]const Node, schema), options, @as([]const ColumnChunk, table.columns) });
        errdefer file.deinit();
        try file.expect(table.columns);
        return file;
    }

    fn deinit(file: *File) void {
        file.reader.deinit();
        gpa.free(file.bytes);
    }

    fn chunk(file: *const File, column: usize) zparq.metadata.ColumnMetaData {
        return file.reader.metadata.row_groups[0].columns[column];
    }

    fn expect(file: *File, columns: []const ColumnChunk) !void {
        try support.expectColumns(&file.reader, columns);
    }

    fn expectBounds(file: *const File, column: usize, exactness: enum { exact, shortened }, min: []const u8, max: []const u8) !void {
        const found = file.chunk(column).statistics.?;
        try std.testing.expectEqualSlices(u8, min, found.min_value.?);
        try std.testing.expectEqualSlices(u8, max, found.max_value.?);
        try std.testing.expectEqual(exactness == .exact, found.is_min_value_exact.?);
        try std.testing.expectEqual(exactness == .exact, found.is_max_value_exact.?);
    }

    fn expectNoBounds(file: *const File, column: usize, nulls: i64) !void {
        const found = file.chunk(column).statistics.?;
        try std.testing.expect(found.min_value == null and found.max_value == null);
        try std.testing.expectEqual(nulls, found.null_count.?);
    }

    fn expectEncodings(file: *const File, encodings: []const Encoding) !void {
        for (encodings, 0..) |encoding, column| {
            const found = file.chunk(column).encodings;
            errdefer std.debug.print("column {d}: {t} is expected\n", .{ column, encoding });
            for ([_]Encoding{ .rle_dictionary, .delta_binary_packed, .delta_length_byte_array, .delta_byte_array, .byte_stream_split }) |other| {
                errdefer std.debug.print("{t} is there: {}\n", .{ other, found.has(other) });
                try std.testing.expectEqual(encoding == other, found.has(other));
            }
        }
    }
};

fn writeParts(allocator: std.mem.Allocator, sink: *std.Io.Writer, table: Table, options: Options) !void {
    var writer = try Writer.init(allocator, sink, table.fields, options);
    defer writer.deinit();
    for ([_][3]usize{ .{ 0, 2, 5 }, .{ 5, 6, 8 } }) |cuts| {
        try writer.beginRowGroup(cuts[2] - cuts[0]);
        for (table.columns) |*column| {
            for (cuts[0..2], cuts[1..]) |start, end| try writer.appendColumn(.{ .batch = column, .offset = start, .len = end - start });
            try writer.endColumn();
        }
    }
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.finish());
}

fn writeBuffered(allocator: std.mem.Allocator, sink: *std.Io.Writer, table: Table, options: BufferedOptions, counts: []const usize) !void {
    var writer = try BufferedWriter.init(allocator, sink, table.fields, options);
    defer writer.deinit();
    var storage: [9]zparq.ColumnView = undefined;
    var offset: usize = 0;
    for (counts) |count| {
        try writer.writeBatch(table.views(&storage, offset, count));
        offset += count;
    }
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.finish());
}

fn sweep(comptime write: anytype, arguments: anytype) !void {
    var sink: Discarding = .init(&.{});
    try std.testing.checkAllAllocationFailures(gpa, write, .{&sink.writer} ++ arguments);
}

const int32: Field = .{ .name = "x", .physical_type = .int32 };
const root: Node = .{ .name = "schema", .num_children = 1 };
const eight = [_]?i32{ 1, -2, 3, -4, 5, -6, 7, -8 };

test "[integration] - [writer]: every codec keeps bits and nulls in both page versions, across pages and groups" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: Table = try .read(arena.allocator(), support.fixtures.flat_plain);
    for ([_]Codec{ .uncompressed, .snappy, .gzip, .zstd, .lz4, .lz4_raw, .brotli }) |codec| {
        for ([_]PageVersion{ .v1, .v2 }) |version| for ([_]bool{ false, true }) |coalesce| {
            var file = try File.from(writeParts, .{ table, Options{ .max_page_rows = 3, .compression = codec, .page_version = version, .coalesce_pages = coalesce } });
            defer file.deinit();
            try file.expect(table.columns);
        };
    }
}

test "[integration] - [writer]: round-trips the codec levels at both ends of their range" {
    for ([_]Codec{ .zstd, .zstd, .brotli, .brotli }, [_]i32{ 1, 22, 0, 11 }) |codec, level| {
        var file = try File.of(.{ .max_page_rows = 3, .compression = codec, .compression_level = level }, .{&eight});
        file.deinit();
    }
}

test "[failure] - [writer]: frees partial state on allocation failure" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: Table = try .read(arena.allocator(), support.fixtures.flat_plain);
    for ([_]Options{
        .{ .max_page_rows = 3, .compression = .uncompressed },
        .{ .max_page_rows = 3, .compression = .gzip, .coalesce_pages = true },
        .{ .max_page_rows = 3, .compression = .zstd, .page_version = .v2 },
        .{ .max_page_rows = 3, .compression = .snappy },
        .{ .max_page_rows = 3, .compression = .lz4_raw, .page_version = .v2 },
        .{ .max_page_rows = 3, .compression = .brotli, .coalesce_pages = true },
    }) |options| try sweep(writeParts, .{ table, options });
}

test "[failure] - [writer]: an allocation that fails under a page index of many pages is out of memory" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: Table = try .of(arena.allocator(), .{&@as([40]?i32, @splat(5))});
    try sweep(Table.write, .{ table, Options{ .max_page_rows = 1 }, Table.one_group });
}

test "[unit] - [writer]: keeps one zstd context for every page of a column" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const column = try columnOf(arena.allocator(), ?i32, &.{ 1, 2, null, 4, 5, 6, 7, 8 });
    var sink: Discarding = .init(&.{});
    var writer = try Writer.init(gpa, &sink.writer, &.{int32}, .{ .compression = .zstd, .max_page_rows = 2 });
    defer writer.deinit();
    try writer.beginRowGroup(8);
    try writer.appendColumn(.{ .batch = &column, .offset = 0, .len = 4 });
    const context = writer.output.encoder.zstd;
    try std.testing.expect(context != null);
    try writer.appendColumn(.{ .batch = &column, .offset = 4, .len = 4 });
    try std.testing.expectEqual(context, writer.output.encoder.zstd);
}

test "[edge] - [writer]: finalizes an empty schema-valid file" {
    var output: Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(gpa, &output.writer, &.{int32}, .{});
    defer writer.deinit();
    try writer.finish();
    var file = try File.open(&output);
    defer file.deinit();
    try std.testing.expectEqual(@as(i64, 0), file.reader.metadata.num_rows);
    try std.testing.expectEqual(@as(usize, 0), file.reader.metadata.key_value_metadata.len);
}

test "[failure] - [writer]: rejects incomplete columns and prevents finalization after sink failure" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const column = try columnOf(arena.allocator(), ?i32, &eight);
    var small: [10]u8 = undefined;
    var sink = std.Io.Writer.fixed(&small);
    var writer = try Writer.init(gpa, &sink, &.{int32}, .{});
    defer writer.deinit();
    try writer.beginRowGroup(8);
    try std.testing.expectError(error.RowCountMismatch, writer.endColumn());
    try std.testing.expectError(error.InvalidState, writer.finish());
    try std.testing.expectError(error.WriteFailed, writer.appendColumn(whole(&column)));
    try std.testing.expectError(error.InvalidState, writer.finish());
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
        var writer = try Writer.init(gpa, sink, &.{int32}, .{});
        defer writer.deinit();
        try std.testing.expectError(error.WriteFailed, writer.finish());
        try std.testing.expectError(error.InvalidState, writer.finish());
        try std.testing.expectError(error.InvalidState, writer.beginRowGroup(1));
    }
}

test "[failure] - [writer init]: rejects invalid schemas and options before writing the magic" {
    const levels_of_a_value = 14;
    const Case = struct { fields: []const Field = &.{int32}, options: Options = .{}, expected: anyerror = error.InvalidOptions };
    for ([_]Case{
        .{ .fields = &.{}, .expected = error.InvalidSchema },
        .{ .fields = &.{ int32, int32 }, .expected = error.InvalidSchema },
        .{ .fields = &.{.{ .name = "", .physical_type = .int32 }}, .expected = error.InvalidSchema },
        .{ .fields = &.{.{ .name = "f", .physical_type = .fixed_len_byte_array }}, .expected = error.InvalidSchema },
        .{ .fields = &.{.{ .name = "x", .physical_type = .int32, .utf8 = true }}, .expected = error.InvalidSchema },
        .{ .options = .{ .max_page_rows = 0 } },
        .{ .options = .{ .max_page_bytes = levels_of_a_value + @sizeOf(i32) - 1 } },
        .{ .fields = &.{ int32, .{ .name = "f", .physical_type = .fixed_len_byte_array, .type_length = 40 } }, .options = .{ .max_page_bytes = 53 } },
        .{ .options = .{ .compression = .lzo }, .expected = error.UnsupportedCompression },
        .{ .options = .{ .compression = .lz4, .compression_level = 1 } },
        .{ .options = .{ .compression = .gzip, .compression_level = 1 } },
        .{ .options = .{ .compression = .snappy, .compression_level = 1 } },
        .{ .options = .{ .compression = .zstd, .compression_level = 0 } },
        .{ .options = .{ .compression = .zstd, .compression_level = 23 } },
        .{ .options = .{ .compression = .brotli, .compression_level = 12 } },
    }) |case| {
        var storage: [8]u8 = undefined;
        var sink = std.Io.Writer.fixed(&storage);
        try std.testing.expectError(case.expected, Writer.init(gpa, &sink, case.fields, case.options));
        try std.testing.expectEqual(@as(usize, 0), sink.buffered().len);
    }
}

test "[integration] - [writer]: rejects nulls in required columns without emitting a page" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const with_null = try columnOf(arena.allocator(), ?i32, &.{ 1, null, 3 });
    const without = try columnOf(arena.allocator(), ?i32, &.{ 1, -2, 3 });
    var output: Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int32, .nullable = false }}, .{});
    defer writer.deinit();
    try writer.beginRowGroup(3);
    try std.testing.expectError(error.InvalidBatch, writer.appendColumn(whole(&with_null)));
    try std.testing.expectEqual(@as(usize, 4), output.written().len);
    try writer.appendColumn(whole(&without));
    try writer.endColumn();
    try writer.finish();
    var file = try File.open(&output);
    defer file.deinit();
    try std.testing.expectEqual(@as(u16, 0), file.reader.metadata.columns[0].max_definition_level);
    try file.expect(&.{without});
}

test "[failure] - [writer]: rejects invalid UTF-8 before emission and bounds metadata" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const invalid = try columnOf(arena.allocator(), ?[]const u8, &.{ "\xff", "b" });
    const valid = try columnOf(arena.allocator(), ?[]const u8, &.{ "a", "b" });
    const without_levels = try columnOf(arena.allocator(), []const u8, &.{ "a", "b" });
    const text: Field = .{ .name = "s", .physical_type = .byte_array, .utf8 = true };
    var output: Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(gpa, &output.writer, &.{text}, .{ .max_row_groups = 1 });
    defer writer.deinit();
    try writer.beginRowGroup(2);
    try std.testing.expectError(error.InvalidBatch, writer.appendLeaf(&without_levels));
    try std.testing.expectError(error.InvalidBatch, writer.appendColumn(whole(&invalid)));
    try std.testing.expectEqual(@as(usize, 4), output.written().len);
    try writer.appendLeaf(&valid);
    try writer.endColumn();
    try std.testing.expectError(error.FooterTooLarge, writer.beginRowGroup(1));
    try writer.finish();

    var bounded = try Writer.init(gpa, &output.writer, &.{text}, .{ .max_footer_bytes = 1 });
    defer bounded.deinit();
    try std.testing.expectError(error.FooterTooLarge, bounded.beginRowGroup(1));
    try std.testing.expectError(error.FooterTooLarge, bounded.finish());
    try std.testing.expectError(error.InvalidState, bounded.finish());
}

test "[edge] - [writer]: the smallest page limit takes a value of every type, with and without a dictionary" {
    for ([_]Policy{ .off, .all }) |policy| {
        var file = try File.of(.{ .max_page_bytes = 22, .dictionary = policy }, .{ &[_]?i64{ 5, -6 }, &[_]i32{ 7, 8 }, &[_]?[]const u8{ "", "text" } });
        file.deinit();
    }
}

test "[failure] - [writer]: a batch whose buffers do not hold what it counts is refused, and the writer goes on" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const Flaw = enum { fewer_slots, short_values, short_validity, more_nulls, short_text, short_offsets };
    const table: Table = try .of(arena.allocator(), .{ &[_]?i32{ null, 3, 3, 3, 3, 3, 3, 3, 3, 3 }, &@as([10]?[]const u8, @splat("t")) });
    var output: Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(gpa, &output.writer, table.fields, .{ .dictionary = .off });
    defer writer.deinit();
    try writer.beginRowGroup(10);
    for (table.columns, [_][]const Flaw{ &.{ .fewer_slots, .short_values, .short_validity, .more_nulls }, &.{ .short_text, .short_offsets } }) |*sound, flaws| {
        for (flaws) |flaw| {
            var broken = sound.*;
            switch (flaw) {
                .fewer_slots => broken.value_count = 4,
                .short_values => broken.value_bytes.items.len = 36,
                .short_validity => broken.validity_bits.items.len = 1,
                .more_nulls => broken.null_slots = 11,
                .short_text => broken.bytes.items.len = 9,
                .short_offsets => broken.offsets.items.len = 10,
            }
            try std.testing.expectError(error.InvalidBatch, writer.appendLeaf(&broken));
            try std.testing.expectError(error.InvalidBatch, writer.appendColumn(whole(&broken)));
        }
        try writer.appendLeaf(sound);
        try writer.endColumn();
    }
    try writer.finish();
    var file = try File.open(&output);
    defer file.deinit();
    try file.expect(table.columns);
}

test "[failure] - [writer]: writeBatch refuses other counts of columns and rows, and starts no group for no rows" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: Table = try .of(arena.allocator(), .{ &eight, &eight });
    var output: Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(gpa, &output.writer, table.fields, .{});
    defer writer.deinit();
    var views: [9]zparq.ColumnView = undefined;
    _ = table.views(&views, 0, 8);
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(views[0..1]));
    views[1].len = 7;
    try std.testing.expectError(error.RowCountMismatch, writer.writeBatch(views[0..2]));
    try writer.writeBatch(table.views(&views, 0, 0));
    try writer.writeBatch(table.views(&views, 0, 8));
    try writer.finish();
    var file = try File.open(&output);
    defer file.deinit();
    try std.testing.expectEqual(@as(usize, 1), file.reader.metadata.row_groups.len);
    try file.expect(table.columns);
}

test "[failure] - [writer]: rejects a zero-row group and nested leaves before emission" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const nested: Table = try .read(arena.allocator(), support.fixtures.nested);
    const column = try columnOf(arena.allocator(), ?i32, &eight);
    var output: Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(gpa, &output.writer, &.{int32}, .{});
    defer writer.deinit();
    try std.testing.expectError(error.RowCountMismatch, writer.beginRowGroup(0));
    try writer.beginRowGroup(8);
    try std.testing.expectError(error.UnsupportedNesting, writer.appendColumn(.{ .batch = &nested.columns[0], .offset = 0, .len = 4 }));
    try writer.appendColumn(whole(&column));
    try writer.endColumn();
    try writer.finish();
    var file = try File.open(&output);
    defer file.deinit();
    try file.expect(&.{column});
}

fn writeStrings(comptime way: enum { values, indices, buffered_indices }, options: Options) ![]u8 {
    var source = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer source.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &source, .{ .fields = &.{0}, .dictionary_fields = if (way == .values) &.{} else &.{0}, .max_rows = 7 });
    defer stream.deinit();
    var output: Allocating = .init(gpa);
    defer output.deinit();
    const text: Field = .{ .name = "s", .physical_type = .byte_array };
    var writer = if (way == .buffered_indices) try BufferedWriter.init(gpa, &output.writer, &.{text}, .{ .writer = options }) else try Writer.init(gpa, &output.writer, &.{text}, options);
    defer writer.deinit();
    while (try stream.next()) |batch| {
        try std.testing.expectEqual(way != .values, batch.columns[0].batch.dictionary);
        try writer.writeBatch(batch.columns);
        if (way == .buffered_indices) try writer.flush();
    }
    try writer.finish();
    return output.toOwnedSlice();
}

test "[integration] - [writer]: a dictionary view is written as its values" {
    for ([_]Policy{ .off, .all }) |policy| {
        const options: Options = .{ .dictionary = policy, .max_page_rows = 5 };
        const expected = try writeStrings(.values, options);
        defer gpa.free(expected);
        inline for (.{ .indices, .buffered_indices }) |way| {
            const actual = try writeStrings(way, options);
            defer gpa.free(actual);
            try std.testing.expectEqualSlices(u8, expected, actual);
        }
    }
}

test "[unit] - [writer]: writes the PLAIN V1 bytes of three int32 values without a codec and statistics" {
    const type_and_sizes = [_]u8{ 0x05, 0x02, 0x00, 0x05, 0x04, 0x24, 0x05, 0x06, 0x24 };
    const checksum = [_]u8{ 0x05, 0x08, 0x9d, 0xf1, 0xbc, 0xf1, 0x0a };
    const three_plain_values_with_rle_levels = [_]u8{ 0x0c, 0x0a, 0x05, 0x02, 0x06, 0x05, 0x04, 0x00, 0x05, 0x06, 0x06, 0x05, 0x08, 0x06, 0x00, 0x00 };
    const levels = [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x03, 0b111 };
    const values = [_]u8{ 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0 };
    const page = type_and_sizes ++ checksum ++ three_plain_values_with_rle_levels ++ levels ++ values;

    const version_and_two_nodes = [_]u8{ 0x05, 0x02, 0x02, 0x09, 0x04, 0x2c };
    const schema = [_]u8{ 0x08, 0x08, 0x06 } ++ "schema".* ++ [_]u8{ 0x05, 0x0a, 0x02, 0x00 };
    const optional_int32_x = [_]u8{ 0x05, 0x02, 0x02, 0x05, 0x06, 0x02, 0x08, 0x08, 0x01, 'x', 0x00 };
    const three_rows_in_one_group_of_one_column = [_]u8{ 0x06, 0x06, 0x06, 0x09, 0x08, 0x1c, 0x09, 0x02, 0x1c };
    const chunk_start = [_]u8{ 0x06, 0x04, 0x08, 0x0c, 0x06 };
    const type_encodings_path_and_codec = [_]u8{ 0x05, 0x02, 0x02, 0x09, 0x04, 0x25, 0x00, 0x06, 0x09, 0x06, 0x18, 0x01, 'x', 0x05, 0x08, 0x00 };
    const count_sizes_and_data_offset = [_]u8{ 0x06, 0x0a, 0x06, 0x06, 0x0c, 0x64, 0x06, 0x0e, 0x64, 0x06, 0x12, 0x08, 0x00, 0x00 };
    const group_size_and_rows = [_]u8{ 0x06, 0x04, 0x64, 0x06, 0x06, 0x06, 0x00 };
    const created_by = [_]u8{ 0x08, 0x0c };
    const footer_head = version_and_two_nodes ++ schema ++ optional_int32_x ++ three_rows_in_one_group_of_one_column ++ chunk_start ++
        type_encodings_path_and_codec ++ count_sizes_and_data_offset ++ group_size_and_rows ++ created_by;
    const stamp = "zparq version " ++ zparq.version;
    comptime std.debug.assert(stamp.len < 0x80);
    const footer = footer_head ++ [_]u8{stamp.len} ++ stamp.* ++ [_]u8{0x00};
    const expected = "PAR1".* ++ page ++ footer ++ std.mem.toBytes(std.mem.nativeToLittle(u32, footer.len)) ++ "PAR1".*;

    var file = try File.of(.{ .compression = .uncompressed, .statistics = false, .page_index = false }, .{ .x = &[_]?i32{ 1, 2, 3 } });
    defer file.deinit();
    try std.testing.expectEqualSlices(u8, &expected, file.bytes);
}

// --- Batches gathered into row groups ---

fn readGroup(allocator: std.mem.Allocator, bytes: []const u8, group: usize) !void {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    for (0..reader.metadata.columns.len) |index| {
        var column = try reader.readColumn(allocator, group, index, .{});
        column.deinit(allocator);
    }
}

test "[integration] - [buffered writer]: combines small batches, and frees what it holds when an allocation fails" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const arguments = .{ try Table.read(arena.allocator(), support.fixtures.flat_plain), BufferedOptions{ .max_group_rows = 3 }, @as([]const usize, &.{ 1, 2, 5 }) };
    var file = try File.from(writeBuffered, arguments);
    defer file.deinit();
    try std.testing.expectEqual(@as(usize, 3), file.reader.metadata.row_groups.len);
    try file.expect(arguments[0].columns);
    try sweep(writeBuffered, arguments);
    for (0..3) |group| try std.testing.checkAllAllocationFailures(gpa, readGroup, .{ file.bytes, group });
}

test "[integration] - [buffered writer]: byte limits split groups and sink failure prevents finish" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: Table = try .of(arena.allocator(), .{&eight});
    var file = try File.from(writeBuffered, .{ table, BufferedOptions{ .max_group_rows = 10, .max_group_bytes = 10 }, @as([]const usize, &.{8}) });
    defer file.deinit();
    try file.expect(table.columns);
    try std.testing.expectEqual(@as(usize, 4), file.reader.metadata.row_groups.len);
    for (file.reader.metadata.row_groups) |group| try std.testing.expectEqual(@as(i64, 2), group.num_rows);

    var storage: [4]u8 = undefined;
    var sink = std.Io.Writer.fixed(&storage);
    var failed = try BufferedWriter.init(gpa, &sink, table.fields, .{});
    defer failed.deinit();
    try failed.writeBatch(&.{whole(&table.columns[0])});
    try std.testing.expectError(error.WriteFailed, failed.flush());
    try std.testing.expectError(error.InvalidState, failed.finish());
    try std.testing.expectError(error.InvalidState, failed.writeBatch(&.{whole(&table.columns[0])}));
}

test "[integration] - [buffered writer]: oversized rows fail and empty input finalizes" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: Table = try .of(arena.allocator(), .{&[_]?[]const u8{ "a", "longer than the 32 bytes of a group" }});
    var sink: Discarding = .init(&.{});
    var writer = try BufferedWriter.init(gpa, &sink.writer, table.fields, .{ .max_group_bytes = 32 });
    defer writer.deinit();
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(&.{}));
    try writer.writeBatch(&.{.{ .batch = &table.columns[0], .offset = 0, .len = 1 }});
    try std.testing.expectEqual(@as(u64, 1), writer.groups.rows);
    try std.testing.expectError(error.GroupTooLarge, writer.writeBatch(&.{.{ .batch = &table.columns[0], .offset = 1, .len = 1 }}));
    try std.testing.expectError(error.InvalidState, writer.finish());

    var empty = try File.from(writeBuffered, .{ table, BufferedOptions{}, @as([]const usize, &.{}) });
    defer empty.deinit();
    try std.testing.expectEqual(@as(i64, 0), empty.reader.metadata.num_rows);
}

test "[integration] - [buffered writer]: copies borrowed input and preserves rows after validation errors" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var column = try columnOf(arena.allocator(), ?[]const u8, &.{ "a", null });
    const kept = try columnOf(arena.allocator(), []const u8, &.{"a"});
    const first: zparq.ColumnView = .{ .batch = &column, .offset = 0, .len = 1 };
    var output: Allocating = .init(gpa);
    defer output.deinit();
    var writer = try BufferedWriter.init(gpa, &output.writer, &.{.{ .name = "s", .physical_type = .byte_array, .nullable = false, .utf8 = true }}, .{});
    defer writer.deinit();
    try writer.writeBatch(&.{first});
    column.bytes.items[0] = 0xff;
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(&.{first}));
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(&.{.{ .batch = &column, .offset = 1, .len = 1 }}));
    try std.testing.expectEqual(@as(u64, 1), writer.groups.rows);
    try writer.finish();
    var file = try File.open(&output);
    defer file.deinit();
    try std.testing.expectEqual(@as(u16, 0), file.reader.metadata.columns[0].max_definition_level);
    try file.expect(&.{kept});
}

test "[failure] - [buffered writer]: rejects zero group limits, nested and dense input" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const nested: Table = try .read(arena.allocator(), support.fixtures.nested);
    var dense = try columnOf(arena.allocator(), ?i32, &eight);
    dense.layout = .dense;
    const past_4_gib = 1 << 33;
    var sink: Discarding = .init(&.{});
    try std.testing.expectError(error.InvalidOptions, BufferedWriter.init(gpa, &sink.writer, &.{int32}, .{ .max_group_rows = 0 }));
    try std.testing.expectError(error.InvalidOptions, BufferedWriter.init(gpa, &sink.writer, &.{int32}, .{ .max_group_bytes = 0 }));
    var writer = try BufferedWriter.init(gpa, &sink.writer, &.{int32}, .{ .max_group_rows = past_4_gib, .max_group_bytes = past_4_gib });
    defer writer.deinit();
    try std.testing.expectError(error.UnsupportedNesting, writer.writeBatch(&.{.{ .batch = &nested.columns[0], .offset = 0, .len = 4 }}));
    try std.testing.expectError(error.InvalidBatch, writer.writeBatch(&.{whole(&dense)}));
    try std.testing.expectEqual(@as(u64, 0), writer.groups.rows);
}

// --- Nested and annotated columns ---

test "[integration] - [nested writer]: preserves levels and records across page boundaries" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var source = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer source.deinit();
    const nested: Table = try .read(arena.allocator(), support.fixtures.nested);
    for ([_]Options{
        .{ .max_page_rows = 2, .compression = .gzip },
        .{ .max_page_rows = 2, .compression = .zstd, .page_version = .v2 },
        .{ .max_page_rows = 2, .compression = .brotli, .page_version = .v2 },
        .{ .max_page_rows = 2, .dictionary = .all, .max_dictionary_page_bytes = 16 },
        .{ .max_page_rows = 2, .encodings = .{ .integer = .delta_binary_packed, .float = .byte_stream_split, .byte_array = .delta_byte_array, .boolean = .rle } },
    }) |options| {
        const arguments = .{ @as([]const Node, source.metadata.schema), options, @as([]const ColumnChunk, nested.columns) };
        try sweep(writeLeaves, arguments);
        var file = try File.from(writeLeaves, arguments);
        defer file.deinit();
        try file.expect(nested.columns);
        for (file.reader.metadata.row_groups[0].columns) |chunk| {
            try std.testing.expect(chunk.statistics != null and chunk.column_index != null and chunk.offset_index != null);
        }
        var stream = try zparq.RecordBatchReader.init(gpa, &file.reader, .{ .fields = &.{0}, .max_rows = 1 });
        defer stream.deinit();
        for (0..3) |_| try std.testing.expect(try stream.next() != null);
        const fourth = (try stream.next()).?;
        try support.expectValues(i32, &.{ 3, 0, 4 }, try fourth.columns[0].batch.values(i32));
        try std.testing.expect(try stream.next() == null);
    }
}

test "[failure] - [writer]: levels that add to a list no element started are refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var source = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer source.deinit();
    const nested: Table = try .read(arena.allocator(), support.fixtures.nested);
    nested.columns[0].rep_levels.items[3] = 1;
    var sink: Discarding = .init(&.{});
    try std.testing.expectError(error.InvalidBatch, writeLeaves(gpa, &sink.writer, source.metadata.schema, .{}, nested.columns));
}

test "[integration] - [writer]: annotated columns keep their logical type, its older form, and their values" {
    const unsigned: LogicalType = .{ .integer = .{ .bit_width = 32, .signed = false } };
    const annotations = [_]?LogicalType{ .date, unsigned, .{ .decimal = .{ .scale = 2, .precision = 9 } }, .json, .@"enum", .bson };
    const older = [_]zparq.ConvertedType{ .date, .uint_32, .decimal, .json, .@"enum", .bson };
    const numbers = [_]i32{ 314, 1 };
    var file = try File.annotated(.{}, &annotations, .{ &numbers, &numbers, &numbers, &[_][]const u8{ "{}", "[1, \"x\"]" }, &[_][]const u8{ "red", "" }, &[_][]const u8{ "\x05\x00\x00\x00\x00", "\xff\x00" } });
    defer file.deinit();
    const schema = file.reader.metadata.schema;
    for (schema[1..], annotations, older) |node, annotation, converted| {
        try std.testing.expectEqualDeep(annotation, node.logical_type);
        try std.testing.expectEqual(converted, node.converted_type.?);
    }
    try std.testing.expectEqual(@as(i32, 2), schema[3].scale.?);
    try std.testing.expectEqual(@as(i32, 9), schema[3].precision.?);
}

test "[failure] - [writer]: an annotation that does not fit its type or cannot be written is refused before any output" {
    const Case = struct { expected: anyerror, physical: zparq.PhysicalType, length: ?i32 = null, annotations: []const LogicalType };
    for ([_]Case{
        .{ .expected = error.InvalidSchema, .physical = .fixed_len_byte_array, .length = 4, .annotations = &.{.float16} },
        .{ .expected = error.InvalidSchema, .physical = .byte_array, .annotations = &.{.uuid} },
        .{ .expected = error.InvalidSchema, .physical = .int32, .annotations = &.{ .json, .@"enum", .bson } },
        .{ .expected = error.UnsupportedType, .physical = .byte_array, .annotations = &.{ .{ .variant = null }, .{ .geometry = null }, .{ .geography = .{ .crs = null, .algorithm = null } }, .file, .{ .unrecognized = 99 } } },
    }) |case| for (case.annotations) |annotation| {
        var output: Allocating = .init(gpa);
        defer output.deinit();
        const node: Node = .{ .name = "x", .physical_type = case.physical, .type_length = case.length, .repetition = .required, .logical_type = annotation };
        try std.testing.expectError(case.expected, Writer.initSchema(gpa, &output.writer, &.{ root, node }, .{}));
        try std.testing.expectEqual(@as(usize, 0), output.written().len);
    };
}

test "[failure] - [writer]: STRING, JSON, and ENUM values that are not UTF-8 are refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const column = try columnOf(arena.allocator(), []const u8, &.{ "good", "\xff" });
    for ([_]LogicalType{ .string, .json, .@"enum" }) |annotation| {
        var sink: Discarding = .init(&.{});
        const node: Node = .{ .name = "x", .physical_type = .byte_array, .repetition = .required, .logical_type = annotation };
        var writer = try Writer.initSchema(gpa, &sink.writer, &.{ root, node }, .{});
        defer writer.deinit();
        try writer.beginRowGroup(2);
        try std.testing.expectError(error.InvalidBatch, writer.appendLeaf(&column));
        try std.testing.expectError(error.InvalidBatch, writer.appendColumn(whole(&column)));
        try writer.appendColumn(.{ .batch = &column, .offset = 0, .len = 1 });
    }
}

test "[integration] - [writer]: a UUID column reads back as 16-byte values" {
    const uuids = [_][16]u8{ "0123456789abcdef".*, @splat(1) };
    var file = try File.annotated(.{}, &.{.uuid}, .{&uuids});
    defer file.deinit();
    var record = try zparq.readRowGroup(gpa, &file.reader, 0);
    defer record.deinit();
    try std.testing.expectEqualStrings("w:16", std.mem.span(record.schema.children.?[0].format.?));
    const values: [*]const u8 = @ptrCast(record.array.children.?[0].buffers.?[1].?);
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&uuids), values[0..@sizeOf(@TypeOf(uuids))]);
}

test "[integration] - [writer]: an UNKNOWN column reads back as an Arrow null array, unless it holds a value" {
    var file = try File.annotated(.{}, &.{.unknown}, .{&[_]?i32{ null, null }});
    defer file.deinit();
    var record = try zparq.readRowGroup(gpa, &file.reader, 0);
    defer record.deinit();
    const array = record.array.children.?[0];
    try std.testing.expectEqualStrings("n", std.mem.span(record.schema.children.?[0].format.?));
    try std.testing.expectEqual(@as(i64, 2), array.length);
    try std.testing.expectEqual(@as(i64, 2), array.null_count);
    try std.testing.expectEqual(@as(i64, 0), array.n_buffers);
    var valued = try File.annotated(.{}, &.{.unknown}, .{&[_]?i32{ null, 5 }});
    defer valued.deinit();
    try std.testing.expectError(error.InvalidMetadata, zparq.readRowGroup(gpa, &valued.reader, 0));
}

// --- Statistics and sizes ---

test "[unit] - [writer metadata]: chunk and row-group sizes count the uncompressed pages" {
    const values = [_]?i32{ 1, -2, null, -4, 5, -6, 7, -8 };
    var plain = try File.of(.{ .compression = .uncompressed }, .{ &values, &values });
    defer plain.deinit();
    var snappy = try File.of(.{ .compression = .snappy }, .{ &values, &values });
    defer snappy.deinit();
    var sum: i64 = 0;
    for (0..2) |column| {
        const size = plain.chunk(column).total_uncompressed_size;
        try std.testing.expectEqual(size, plain.chunk(column).total_compressed_size);
        try std.testing.expectEqual(size, snappy.chunk(column).total_uncompressed_size);
        sum += size;
    }
    try std.testing.expectEqual(sum, plain.reader.metadata.row_groups[0].total_byte_size);
    try std.testing.expectEqual(sum, snappy.reader.metadata.row_groups[0].total_byte_size);
}

test "[unit] - [writer statistics]: int32 chunk bounds and null counts span pages" {
    var file = try File.of(.{ .max_page_rows = 2 }, .{&[_]?i32{ 5, null, -3, 7, null, null }});
    defer file.deinit();
    try file.expectBounds(0, .exact, &.{ 0xfd, 0xff, 0xff, 0xff }, &.{ 7, 0, 0, 0 });
    const chunk = file.chunk(0);
    try std.testing.expectEqual(@as(i64, 3), chunk.statistics.?.null_count.?);
    try std.testing.expect(chunk.column_index != null and chunk.offset_index != null);
}

test "[unit] - [writer statistics]: bounds follow the order of the column's type" {
    const unsigned: LogicalType = .{ .integer = .{ .bit_width = 32, .signed = false } };
    const signed_big_endian: LogicalType = .{ .decimal = .{ .scale = 2, .precision = 9 } };
    var file = try File.annotated(.{}, &.{ unsigned, signed_big_endian, null, .unknown }, .{
        &[_]i32{ 1, -1, 2, 3 },
        &[_][]const u8{ "\x00\x05", "\xff\xfb", "\x01\x00", "\x00" },
        &[_][]const u8{ "apple", "zz", "Zebra", "\xc3\xa9" },
        &[_]bool{ true, false, true, true },
    });
    defer file.deinit();
    try file.expectBounds(0, .exact, &.{ 1, 0, 0, 0 }, &.{ 0xff, 0xff, 0xff, 0xff });
    try file.expectBounds(1, .exact, "\xff\xfb", "\x01\x00");
    try file.expectBounds(2, .exact, "Zebra", "\xc3\xa9");
    try file.expectNoBounds(3, 0);
}

fn expectFloatBounds(comptime T: type, values: []const T, min: T, max: T, nans: i64) !void {
    var file = try File.of(.{}, .{values});
    defer file.deinit();
    try std.testing.expectEqual(zparq.metadata.ColumnOrder.ieee_754_total, file.reader.metadata.column_orders[0]);
    try std.testing.expectEqual(nans, file.chunk(0).statistics.?.nan_count.?);
    try file.expectBounds(0, .exact, std.mem.asBytes(&min), std.mem.asBytes(&max));
}

test "[unit] - [writer statistics]: float bounds follow the IEEE total order and count NaN apart" {
    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    try expectFloatBounds(f64, &.{ nan, -0.0, 2.5 }, -0.0, 2.5, 1);
    try expectFloatBounds(f64, &.{ 0.0, -0.0 }, -0.0, 0.0, 0);
    try expectFloatBounds(f64, &.{ inf, -0.0, 0.0, -inf, nan }, -inf, inf, 1);
    try expectFloatBounds(f32, &.{ std.math.nan(f32), -0.0, 0.0, 2.5 }, -0.0, 2.5, 1);
}

test "[edge] - [writer statistics]: a double chunk of only NaN has its smallest and largest NaN as bounds" {
    const nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0000));
    const negative_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0000));
    try expectFloatBounds(f64, &.{ nan, negative_nan, nan }, negative_nan, nan, 3);
    try expectFloatBounds(f64, &.{nan}, nan, nan, 1);

    var file = try File.of(.{}, .{&[_]f64{ nan, nan }});
    defer file.deinit();
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(gpa);
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const index = try zparq.metadata.parseColumnIndex(arena.allocator(), try file.reader.indexBytes(&buffer, file.chunk(0).column_index.?));
    try std.testing.expectEqual(false, index.null_pages[0]);
    try std.testing.expectEqualSlices(u8, std.mem.asBytes(&nan), index.min_values[0]);
    try std.testing.expectEqualSlices(u8, std.mem.asBytes(&nan), index.max_values[0]);
}

test "[unit] - [writer statistics]: float16 bounds and each leaf's column order follow its type" {
    const negative_zero: [2]u8 = .{ 0x00, 0x80 };
    const nan: [2]u8 = .{ 0x00, 0x7e };
    const largest_finite: [2]u8 = .{ 0xff, 0x7b };
    const smallest: [2]u8 = .{ 0x01, 0x00 };
    var file = try File.annotated(.{}, &.{ null, null, .float16 }, .{ &[_]i32{ 1, 2, 3, 4 }, &[_]f64{ 1, 2, 3, 4 }, &[_][2]u8{ negative_zero, nan, largest_finite, smallest } });
    defer file.deinit();
    try std.testing.expectEqualSlices(zparq.metadata.ColumnOrder, &.{ .type_defined, .ieee_754_total, .ieee_754_total }, file.reader.metadata.column_orders);
    try std.testing.expectEqual(@as(i64, 1), file.chunk(2).statistics.?.nan_count.?);
    try file.expectBounds(2, .exact, &negative_zero, &largest_finite);
}

test "[edge] - [writer statistics]: a shortened bound is a value of its column and says so, and numbers stay whole" {
    const signed_big_endian: LogicalType = .{ .decimal = .{ .scale = 0, .precision = 9 } };
    var file = try File.annotated(.{ .truncate_bounds = 3 }, &.{ null, .string, null, signed_big_endian }, .{
        &[_][]const u8{ "apple", "cherry" },
        &[_][]const u8{ "a\u{e9}t\u{e9}", "\u{17c}\u{f3}\u{142}w" },
        &[_][4]u8{ "\x00\x01\x02\x03".*, "\xfe\xff\xff\xff".* },
        &[_][]const u8{ "\x00\x00\x00\x01", "\x00\x01\x00\x00" },
    });
    defer file.deinit();
    try file.expectBounds(0, .shortened, "app", "chf");
    try file.expectBounds(1, .shortened, "a\u{e9}", "\u{17d}");
    try file.expectBounds(2, .exact, "\x00\x01\x02\x03", "\xfe\xff\xff\xff");
    try file.expectBounds(3, .exact, "\x00\x00\x00\x01", "\x00\x01\x00\x00");
    var half = try File.of(.{ .truncate_bounds = 3 }, .{&[_][]const u8{ "ab", "cherry" }});
    defer half.deinit();
    const stated = half.chunk(0).statistics.?;
    try std.testing.expect(stated.is_min_value_exact.? and !stated.is_max_value_exact.?);
}

test "[unit] - [page index]: names the rows, the bytes, the nulls, and the bounds of each page, and their order" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const falling = [_]?i32{ 5, 4, 3, null, null, null, 2, 1 };
    const rising = [_]?i32{ 1, 2, 3, null, null, null, 4, 5 };
    const rises_in_zigzag = 2 * 1;
    const falls_in_zigzag = 2 * 2;
    for ([_][8]?i32{ rising, falling }, [_]u8{ rises_in_zigzag, falls_in_zigzag }) |values, order| {
        var file = try File.of(.{ .max_page_rows = 2, .dictionary = .off }, .{&values});
        defer file.deinit();
        const chunk = file.chunk(0);
        var buffer: std.ArrayList(u8) = .empty;
        const pages = try zparq.metadata.parseOffsetIndex(arena.allocator(), try file.reader.indexBytes(&buffer, chunk.offset_index.?));
        var at = chunk.data_page_offset;
        for (pages, [_]i64{ 0, 2, 4, 6 }) |page, first_row| {
            try std.testing.expectEqual(first_row, page.first_row);
            try std.testing.expectEqual(at, page.offset);
            at += page.compressed_size;
        }
        try std.testing.expectEqual(chunk.data_page_offset + chunk.total_compressed_size, at);

        const bytes = try file.reader.indexBytes(&buffer, chunk.column_index.?);
        const index = try zparq.metadata.parseColumnIndex(arena.allocator(), bytes);
        try std.testing.expectEqualSlices(bool, &.{ false, false, true, false }, index.null_pages);
        try std.testing.expectEqualSlices(i64, &.{ 0, 1, 2, 0 }, index.null_counts.?);
        for ([_]usize{ 0, 1, 3 }) |page| {
            const present = [_]i32{ values[2 * page].?, values[2 * page + 1] orelse values[2 * page].? };
            try std.testing.expectEqualSlices(u8, std.mem.asBytes(&@min(present[0], present[1])), index.min_values[page]);
            try std.testing.expectEqualSlices(u8, std.mem.asBytes(&@max(present[0], present[1])), index.max_values[page]);
        }
        const i32_type = 5;
        const fourth_field_in_zigzag = 2 * 4;
        try std.testing.expect(std.mem.indexOf(u8, bytes, &.{ i32_type, fourth_field_in_zigzag, order }) != null);
    }
}

test "[edge] - [writer statistics]: bounds over max_bound_bytes are omitted with the column index" {
    var file = try File.of(.{ .max_bound_bytes = 4 }, .{&[_][]const u8{ "apple", "cherry" }});
    defer file.deinit();
    try file.expectNoBounds(0, 0);
    try std.testing.expect(file.chunk(0).column_index == null and file.chunk(0).offset_index != null);
}

test "[edge] - [writer statistics]: an all-null chunk writes its null count, and neither bounds nor a dictionary" {
    var file = try File.of(.{ .max_page_rows = 2, .dictionary = .all }, .{ &@as([4]?i32, @splat(null)), &@as([4]?[]const u8, @splat(null)) });
    defer file.deinit();
    for (0..2) |column| {
        const chunk = file.chunk(column);
        try file.expectNoBounds(column, 4);
        try std.testing.expect(chunk.column_index != null);
        try std.testing.expect(chunk.dictionary_page_offset == null and !chunk.encodings.has(.rle_dictionary));
    }
}

test "[unit] - [writer statistics]: statistics and page index are off on request" {
    var file = try File.of(.{ .statistics = false, .page_index = false }, .{&[_]?i32{ 1, 2 }});
    defer file.deinit();
    const chunk = file.chunk(0);
    try std.testing.expect(chunk.statistics == null and chunk.column_index == null and chunk.offset_index == null);
    try std.testing.expectEqual(@as(usize, 0), file.reader.metadata.column_orders.len);
}

test "[regression] - [writer statistics]: page bounds without statistics state their order, so a filter skips pages" {
    var file = try File.of(.{ .statistics = false, .max_page_rows = 2 }, .{ &[_]i32{ 1, 2, 3, 4 }, &[_]f64{ 1, 2, 3, 4 } });
    defer file.deinit();
    try std.testing.expect(file.chunk(0).statistics == null and file.chunk(0).column_index != null);
    try std.testing.expectEqualSlices(zparq.metadata.ColumnOrder, &.{ .type_defined, .ieee_754_total }, file.reader.metadata.column_orders);
    var stream = try zparq.RecordBatchReader.init(gpa, &file.reader, .{ .filter = &.{.{ .field = 0, .op = .{ .gt = .{ .signed = 2 } } }} });
    defer stream.deinit();
    try support.expectValues(i32, &.{ 3, 4 }, try (try stream.next()).?.columns[0].values(i32));
}

test "[unit] - [writer statistics]: INT96 chunks carry null counts and no column orders" {
    var file = try File.of(.{}, .{&[_]?[12]u8{ @splat(7), null, @splat(1) }});
    defer file.deinit();
    try file.expectNoBounds(0, 1);
    try std.testing.expectEqual(@as(usize, 0), file.reader.metadata.column_orders.len);
}

// --- Dictionaries and encodings ---

const distinct_strings = blk: {
    var names: [20][]const u8 = undefined;
    for (&names, 0..) |*name, i| name.* = std.fmt.comptimePrint("v{d}", .{i});
    break :blk names;
};

test "[integration] - [writer dictionary]: byte arrays round-trip with index runs across pages" {
    var file = try File.of(.{ .max_page_rows = 3 }, .{&[_][]const u8{ "alpha", "beta", "alpha", "alpha", "", "beta", "alpha", "gamma", "beta", "alpha" }});
    defer file.deinit();
    try std.testing.expect(file.chunk(0).encodings.has(.rle_dictionary) and file.chunk(0).dictionary_page_offset != null);
}

test "[integration] - [writer dictionary]: a dictionary past its bound falls back to PLAIN for the rest of the chunk" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: Table = try .of(arena.allocator(), .{&distinct_strings});
    const options: Options = .{ .dictionary = .byte_arrays, .max_page_rows = 4, .max_dictionary_page_bytes = 32 };
    try sweep(Table.write, .{ table, options, Table.one_group });
    var file = try File.holding(options, table);
    defer file.deinit();
    const chunk = file.chunk(0);
    try std.testing.expect(chunk.encodings.has(.rle_dictionary) and chunk.encodings.has(.plain) and chunk.dictionary_page_offset != null);
    try std.testing.expectEqual(@as(i64, 0), chunk.statistics.?.null_count.?);
    try file.expectBounds(0, .exact, "v0", "v9");
}

test "[regression] - [writer dictionary]: coalesced pages keep the dictionary within its bound" {
    var lengths: [2]i64 = undefined;
    for (&lengths, [_]Options{
        .{ .dictionary = .byte_arrays, .max_dictionary_page_bytes = 32, .max_page_rows = 1 },
        .{ .dictionary = .byte_arrays, .max_dictionary_page_bytes = 32, .coalesce_pages = true },
    }) |*length, options| {
        var file = try File.of(options, .{&distinct_strings});
        defer file.deinit();
        length.* = file.chunk(0).data_page_offset - file.chunk(0).dictionary_page_offset.?;
    }
    try std.testing.expectEqual(lengths[0], lengths[1]);
}

test "[unit] - [writer dictionary]: the policy picks the fixed-width types and PLAIN is kept when off" {
    for ([_]Policy{ .byte_arrays, .all, .off }, [_]Encoding{ .plain, .rle_dictionary, .plain }) |policy, encoding| {
        var file = try File.of(.{ .dictionary = policy, .max_page_rows = 4 }, .{
            &[_]i64{ 7, 7, 3, 7, 3, 9 },
            &[_][4]u8{ "abcd".*, "9999".*, "abcd".*, @splat(0), "9999".*, "abcd".* },
            &[_]f32{ 1.5, -0.0, 1.5, 0.0, -0.0, 2.25 },
        });
        defer file.deinit();
        try file.expectEncodings(&@as([3]Encoding, @splat(encoding)));
        for (0..3) |column| try std.testing.expectEqual(encoding == .rle_dictionary, file.chunk(column).dictionary_page_offset != null);
    }
}

fn mixedTable(arena: std.mem.Allocator) !Table {
    const rows = 37;
    const words = [_][]const u8{ "delta", "deltas", "delta", "", "dewy", "dew", "zebra", "delta" };
    var narrow: [rows]?i32 = @splat(null);
    var wide: [rows]?i64 = @splat(null);
    var real: [rows]?f64 = @splat(null);
    var text: [rows]?[]const u8 = @splat(null);
    var fixed: [rows]?[3]u8 = @splat(null);
    var flag: [rows]?bool = @splat(null);
    var walk: i64 = 0;
    for (0..rows) |i| {
        walk += if (i % 3 == 0) -1_000_000_007 else 1_000_000_007 * @as(i64, @intCast(i % 5));
        if (i / 5 == 1 or i % 5 == 2) continue;
        narrow[i] = switch (i % 4) {
            0 => std.math.maxInt(i32),
            1 => std.math.minInt(i32),
            2 => @intCast(i * 7),
            else => -@as(i32, @intCast(i)),
        };
        wide[i] = walk;
        real[i] = if (i % 6 == 0) -0.0 else @as(f64, @floatFromInt(i)) / 4.0;
        text[i] = words[i % words.len];
        fixed[i] = .{ 'k', @intCast(i / 3), @truncate(i * 37) };
        flag[i] = i % 9 < 4;
    }
    return .of(arena, .{ &narrow, &wide, &real, &text, &fixed, &flag });
}

const encoding_cases = [_]struct { options: Options, encodings: [6]Encoding }{
    .{
        .options = .{ .max_page_rows = 5, .dictionary = .off, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_length_byte_array, .float = .byte_stream_split } },
        .encodings = .{ .delta_binary_packed, .delta_binary_packed, .byte_stream_split, .delta_length_byte_array, .plain, .plain },
    },
    .{
        .options = .{ .max_page_rows = 5, .dictionary = .off, .encodings = .{ .byte_array = .delta_byte_array, .fixed_len_byte_array = .delta_byte_array } },
        .encodings = .{ .plain, .plain, .plain, .delta_byte_array, .delta_byte_array, .plain },
    },
    .{
        .options = .{ .max_page_rows = 5, .dictionary = .off, .encodings = .{ .integer = .byte_stream_split, .fixed_len_byte_array = .byte_stream_split } },
        .encodings = .{ .byte_stream_split, .byte_stream_split, .plain, .plain, .byte_stream_split, .plain },
    },
    .{
        .options = .{ .max_page_rows = 7, .dictionary = .off, .coalesce_pages = true, .encodings = .{ .float = .byte_stream_split, .integer = .delta_binary_packed, .boolean = .rle } },
        .encodings = .{ .delta_binary_packed, .delta_binary_packed, .byte_stream_split, .plain, .plain, .rle },
    },
    .{
        .options = .{ .max_page_rows = 5, .compression = .zstd, .page_version = .v2, .dictionary = .off, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_byte_array, .float = .byte_stream_split, .boolean = .rle } },
        .encodings = .{ .delta_binary_packed, .delta_binary_packed, .byte_stream_split, .delta_byte_array, .plain, .rle },
    },
};

const after_a_dictionary = [_]Options{
    .{ .max_page_rows = 5, .dictionary = .all, .max_dictionary_page_bytes = 24, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_byte_array, .float = .byte_stream_split } },
    .{ .max_page_rows = 5, .compression = .snappy, .dictionary = .all, .max_dictionary_page_bytes = 24, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_length_byte_array, .float = .byte_stream_split, .boolean = .rle } },
};

test "[integration] - [writer encodings]: every encoding round-trips with nulls, alone and after a dictionary" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try mixedTable(arena.allocator());
    for (encoding_cases) |case| {
        var file = try File.holding(case.options, table);
        defer file.deinit();
        try file.expectEncodings(&case.encodings);
    }
    for (after_a_dictionary, [_]Encoding{ .delta_byte_array, .delta_length_byte_array }) |options, of_text| {
        var file = try File.holding(options, table);
        defer file.deinit();
        for ([_]Encoding{ .delta_binary_packed, .delta_binary_packed, .byte_stream_split, of_text }, 0..) |encoding, column| {
            const found = file.chunk(column).encodings;
            try std.testing.expect(found.has(.rle_dictionary) and found.has(encoding));
        }
    }
}

test "[failure] - [writer encodings]: frees partial state on allocation failure with each encoding" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try mixedTable(arena.allocator());
    for (encoding_cases[0..4]) |case| try sweep(Table.write, .{ table, case.options, Table.one_group });
    try sweep(Table.write, .{ table, after_a_dictionary[0], Table.one_group });
}

test "[edge] - [writer encodings]: a delta page larger than its PLAIN size is still written" {
    var values: [16]i64 = undefined;
    for (&values, 0..) |*value, i| value.* = @as(i64, @intCast(i)) *% 0x5555_5555_5555_5555;
    var file = try File.of(.{ .max_page_rows = 16, .max_page_bytes = 128, .dictionary = .off, .encodings = .{ .integer = .delta_binary_packed } }, .{&values});
    defer file.deinit();
    try file.expectEncodings(&.{.delta_binary_packed});
}

// --- Metadata and settings of a file ---

test "[unit] - [writer metadata]: pairs are written in the order they were first set, with their last value" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const column = try columnOf(arena.allocator(), ?i32, &eight);
    var output: Allocating = .init(gpa);
    defer output.deinit();
    var writer = try Writer.init(gpa, &output.writer, &.{int32}, .{});
    defer writer.deinit();
    var text = "one".*;
    try writer.setKeyValue("first", &text);
    text = "???".*;
    try writer.setKeyValue("alone", null);
    try writer.beginRowGroup(8);
    try writer.setKeyValue("é", "");
    try writer.appendColumn(whole(&column));
    try writer.endColumn();
    try writer.setKeyValue("rows", "3");
    try writer.setKeyValue("alone", "no more");
    try writer.setKeyValue("rows", null);
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.setKeyValue("late", "x"));
    var file = try File.open(&output);
    defer file.deinit();
    const expected = [_]KeyValue{ .{ .key = "first", .value = "one" }, .{ .key = "alone", .value = "no more" }, .{ .key = "é", .value = "" }, .{ .key = "rows", .value = null } };
    try std.testing.expectEqualDeep(@as([]const KeyValue, &expected), file.reader.metadata.key_value_metadata);
}

test "[unit] - [writer metadata]: a new value takes the place of the one before it in memory" {
    var counting = std.testing.FailingAllocator.init(gpa, .{});
    var sink: Discarding = .init(&.{});
    var writer = try Writer.init(counting.allocator(), &sink.writer, &.{int32}, .{});
    defer writer.deinit();
    try writer.setKeyValue("rows", comptime support.repeat("1", 1000));
    const held = counting.allocated_bytes - counting.freed_bytes;
    for (0..100) |_| try writer.setKeyValue("rows", comptime support.repeat("2", 1000));
    try std.testing.expectEqual(held, counting.allocated_bytes - counting.freed_bytes);
}

test "[failure] - [writer metadata]: text that is not UTF-8 and text past the footer limit are refused" {
    var sink: Discarding = .init(&.{});
    var writer = try Writer.init(gpa, &sink.writer, &.{int32}, .{ .max_footer_bytes = 2048 });
    defer writer.deinit();
    try std.testing.expectError(error.InvalidOptions, writer.setKeyValue("k", "\xff"));
    try std.testing.expectError(error.InvalidOptions, writer.setKeyValue("\xc3", "v"));
    try std.testing.expectError(error.FooterTooLarge, writer.setKeyValue("k", comptime support.repeat("v", 2048)));
    try writer.setKeyValue("k", comptime support.repeat("v", 1200));
    try writer.setKeyValue("l", comptime support.repeat("v", 1200));
    try std.testing.expectError(error.FooterTooLarge, writer.finish());
}

fn writePairs(allocator: std.mem.Allocator, sink: *std.Io.Writer) !void {
    var writer = try Writer.init(allocator, sink, &.{int32}, .{ .columns = &.{.{ .path = "x", .encoding = .delta_binary_packed }} });
    defer writer.deinit();
    for ([_][]const u8{ "a", "b", "a", "c" }) |key| try writer.setKeyValue(key, "value");
    try writer.finish();
}

test "[failure] - [writer metadata]: an allocation failure at any point leaks nothing" {
    try sweep(writePairs, .{});
}

test "[integration] - [writer metadata]: the buffered and the record writer pass pairs on" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const column = try support.Typed.make(arena.allocator(), "i", "x", 1, &.{ null, &[_]i32{5} }, .{});
    const table = try support.Typed.table(arena.allocator(), 1, &.{column});
    inline for (.{ BufferedWriter, zparq.writer.RecordWriter }) |Kind| {
        var output: Allocating = .init(gpa);
        defer output.deinit();
        var writer = try Kind.init(gpa, &output.writer, if (Kind == BufferedWriter) &.{int32} else &table.schema, .{});
        defer writer.deinit();
        try writer.setKeyValue("k", "value");
        try writer.finish();
        try std.testing.expectError(error.InvalidState, writer.setKeyValue("k", "late"));
        var file = try File.open(&output);
        defer file.deinit();
        try std.testing.expectEqualDeep(@as([]const KeyValue, &.{.{ .key = "k", .value = "value" }}), file.reader.metadata.key_value_metadata);
    }
}

fn idsAndHalves(arena: std.mem.Allocator, comptime rows: usize) !Table {
    var ids: [rows]i64 = undefined;
    var halves: [rows]f64 = undefined;
    for (&ids, &halves, 0..) |*id, *half, i| {
        id.* = @intCast(i);
        half.* = @as(f64, @floatFromInt(i)) / 2;
    }
    return .of(arena, .{ .id = &ids, .half = &halves });
}

test "[unit] - [writer order]: each row group declares the sorting columns" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const order = [_]zparq.metadata.SortingColumn{ .{ .column = 1, .descending = true, .nulls_first = true }, .{ .column = 0 } };
    const table = try idsAndHalves(arena.allocator(), 8);
    var file = try File.from(Table.write, .{ table, Options{ .sorting_columns = &order }, @as(usize, 4) });
    defer file.deinit();
    try std.testing.expectEqual(@as(usize, 2), file.reader.metadata.row_groups.len);
    for (file.reader.metadata.row_groups) |group| try std.testing.expectEqualSlices(zparq.metadata.SortingColumn, &order, group.sorting_columns);
    try std.testing.expectError(error.InvalidOptions, File.holding(.{ .sorting_columns = &.{.{ .column = 2 }} }, table));
}

test "[unit] - [writer columns]: a column's own encoding is used, with its dictionary only when asked for" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try idsAndHalves(arena.allocator(), 40);
    for ([_]bool{ false, true }) |coalesce| {
        for ([_][]const ColumnOptions{
            &.{},
            &.{.{ .path = "id", .encoding = .delta_binary_packed }},
            &.{ .{ .path = "half", .encoding = .byte_stream_split }, .{ .path = "id", .dictionary = false } },
        }, [_][2]Encoding{ .{ .rle_dictionary, .rle_dictionary }, .{ .delta_binary_packed, .rle_dictionary }, .{ .plain, .byte_stream_split } }) |columns, encodings| {
            var file = try File.holding(.{ .dictionary = .all, .max_page_rows = 8, .columns = columns, .coalesce_pages = coalesce }, table);
            defer file.deinit();
            try file.expectEncodings(&encodings);
        }
        const both: ColumnOptions = .{ .path = "id", .encoding = .delta_binary_packed, .dictionary = true };
        var file = try File.holding(.{ .dictionary = .all, .max_dictionary_page_bytes = 32, .max_page_rows = 8, .columns = &.{both}, .coalesce_pages = coalesce }, table);
        defer file.deinit();
        try std.testing.expect(file.chunk(0).encodings.has(.rle_dictionary) and file.chunk(0).encodings.has(.delta_binary_packed));
        try std.testing.expect(file.chunk(1).encodings.has(.rle_dictionary));
    }
}

test "[unit] - [writer columns]: a column is compressed with its own codec" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try idsAndHalves(arena.allocator(), 3000);
    const Case = struct { file: Codec, columns: []const ColumnOptions, codecs: [2]Codec };
    for ([_]Case{
        .{ .file = .zstd, .columns = &.{.{ .path = "half", .compression = .uncompressed }}, .codecs = .{ .zstd, .uncompressed } },
        .{ .file = .uncompressed, .columns = &.{.{ .path = "half", .compression = .lz4_raw, .encoding = .byte_stream_split }}, .codecs = .{ .uncompressed, .lz4_raw } },
        .{ .file = .brotli, .columns = &.{ .{ .path = "half", .compression = .gzip }, .{ .path = "id", .compression = .snappy, .dictionary = true } }, .codecs = .{ .snappy, .gzip } },
    }) |case| for ([_]PageVersion{ .v1, .v2 }) |version| {
        var file = try File.holding(.{ .dictionary = .off, .max_page_rows = 1000, .compression = case.file, .columns = case.columns, .page_version = version }, table);
        defer file.deinit();
        for (case.codecs, 0..) |codec, column| {
            const chunk = file.chunk(column);
            try std.testing.expectEqual(codec, chunk.codec);
            if (codec == .uncompressed) try std.testing.expectEqual(chunk.total_uncompressed_size, chunk.total_compressed_size);
        }
    };
}

fn chunkSizes(table: Table, level: ?i32, columns: []const ColumnOptions) ![2]i64 {
    var file = try File.holding(.{ .dictionary = .off, .max_page_rows = 1000, .compression_level = level, .columns = columns }, table);
    defer file.deinit();
    return .{ file.chunk(0).total_compressed_size, file.chunk(1).total_compressed_size };
}

test "[unit] - [writer columns]: a column's level is its own, the file's, or the default of the codec it names" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try idsAndHalves(arena.allocator(), 3000);
    const low = try chunkSizes(table, 1, &.{});
    const usual = try chunkSizes(table, null, &.{});
    const high = try chunkSizes(table, 19, &.{});
    for (0..2) |column| try std.testing.expect(high[column] < usual[column] and usual[column] != low[column]);
    for ([_]struct { level: ?i32, column: ColumnOptions, expected: [2]i64 }{
        .{ .level = 1, .column = .{ .path = "id", .compression_level = 19 }, .expected = .{ high[0], low[1] } },
        .{ .level = 19, .column = .{ .path = "id", .encoding = .plain }, .expected = high },
        .{ .level = 19, .column = .{ .path = "id", .compression = .zstd }, .expected = .{ usual[0], high[1] } },
        .{ .level = null, .column = .{ .path = "half", .compression = .zstd, .compression_level = 1 }, .expected = .{ usual[0], low[1] } },
    }) |case| try std.testing.expectEqual(case.expected, try chunkSizes(table, case.level, &.{case.column}));
}

test "[failure] - [writer columns]: settings that name no column or do not fit its type are refused" {
    const fields = [_]Field{ .{ .name = "n", .physical_type = .int32 }, .{ .name = "s", .physical_type = .byte_array }, .{ .name = "b", .physical_type = .boolean } };
    var output: Allocating = .init(gpa);
    defer output.deinit();
    for ([_]Options{
        .{ .columns = &.{.{ .path = "missing", .encoding = .plain }} },
        .{ .columns = &.{.{ .path = "n.x" }} },
        .{ .columns = &.{ .{ .path = "n", .encoding = .plain }, .{ .path = "n", .dictionary = true } } },
        .{ .columns = &.{.{ .path = "n", .encoding = .delta_byte_array }} },
        .{ .columns = &.{.{ .path = "n", .encoding = .rle }} },
        .{ .columns = &.{.{ .path = "n", .encoding = .rle_dictionary }} },
        .{ .columns = &.{.{ .path = "s", .encoding = .byte_stream_split }} },
        .{ .columns = &.{.{ .path = "b", .encoding = .delta_binary_packed }} },
        .{ .columns = &.{.{ .path = "b", .dictionary = true }} },
        .{ .columns = &.{.{ .path = "n", .compression_level = 23 }} },
        .{ .columns = &.{.{ .path = "n", .compression = .brotli, .compression_level = 12 }} },
        .{ .columns = &.{.{ .path = "n", .compression = .snappy, .compression_level = 1 }} },
        .{ .columns = &.{.{ .path = "n", .compression_level = 3 }}, .compression = .uncompressed },
    }) |options| try std.testing.expectError(error.InvalidOptions, Writer.init(gpa, &output.writer, &fields, options));
    try std.testing.expectError(error.UnsupportedCompression, Writer.init(gpa, &output.writer, &fields, .{ .columns = &.{.{ .path = "n", .compression = .lzo }} }));
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
    var writer = try Writer.init(gpa, &output.writer, &fields, .{ .columns = &.{ .{ .path = "b", .encoding = .rle, .dictionary = false }, .{ .path = "s", .encoding = .delta_byte_array } } });
    writer.deinit();
}

// --- Pages of lists ---

fn listSchema(element: zparq.PhysicalType) [4]Node {
    return .{
        root,
        .{ .name = "list", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .repetition = .optional, .physical_type = element },
    };
}

fn listsOf(arena: std.mem.Allocator, lengths: []const ?usize) !ColumnChunk {
    var column: ColumnChunk = .{ .physical_type = .int32, .max_definition_level = 3, .max_repetition_level = 1, .element_definition_level = 2, .row_count = lengths.len };
    for (lengths) |length| {
        const count = length orelse 0;
        for (0..@max(count, 1)) |k| {
            try column.rep_levels.append(arena, @intFromBool(k > 0));
            try column.def_levels.append(arena, if (length == null) 0 else if (count == 0) 1 else 3);
        }
        column.null_entries += @intFromBool(count == 0);
        for (0..count) |_| {
            try column.value_bytes.appendSlice(arena, std.mem.asBytes(&@as(i32, @intCast(column.value_count))));
            column.value_count += 1;
        }
    }
    column.len = column.def_levels.items.len;
    return column;
}

fn firstRows(arena: std.mem.Allocator, column: ColumnChunk, options: Options) ![]const i64 {
    var file = try File.from(writeLeaves, .{ @as([]const Node, &listSchema(.int32)), options, @as([]const ColumnChunk, &.{column}) });
    defer file.deinit();
    try file.expect(&.{column});
    const location = file.chunk(0).offset_index orelse return &.{};
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(gpa);
    const pages = try zparq.metadata.parseOffsetIndex(arena, try file.reader.indexBytes(&buffer, location));
    const rows = try arena.alloc(i64, pages.len);
    for (rows, pages) |*row, page| row.* = page.first_row;
    return rows;
}

test "[unit] - [writer pages]: a page of lists starts at a row, and a long row has a page of its own" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const column = try listsOf(arena.allocator(), &.{ 1, 5, 2, 9, 0, null, 3 });
    const level_sections = 8;
    const levels_and_value = 6 + @sizeOf(i32);
    const four_entries = level_sections + 4 * levels_and_value;
    for ([_]Options{
        .{ .max_page_rows = 4 },
        .{ .max_page_rows = 4, .page_version = .v2 },
        .{ .max_page_rows = 4, .dictionary = .all },
        .{ .max_page_rows = 4, .dictionary = .off, .encodings = .{ .integer = .delta_binary_packed }, .compression = .zstd },
        .{ .max_page_bytes = four_entries, .dictionary = .off },
    }) |options| try std.testing.expectEqualSlices(i64, &.{ 0, 1, 2, 3, 4, 6 }, try firstRows(arena.allocator(), column, options));
    try std.testing.expectEqualSlices(i64, &.{0}, try firstRows(arena.allocator(), column, .{}));
    try std.testing.expectEqualSlices(i64, &.{}, try firstRows(arena.allocator(), column, .{ .max_page_rows = 4, .page_index = false }));
}

test "[regression] - [writer pages]: a version 2 page never splits a row, with or without a page index" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const column = try listsOf(arena.allocator(), &.{ 1, 5, 2, 9, 0, null, 3 });
    const entries_nulls_and_rows = [_][3]u8{ .{ 1, 0, 1 }, .{ 5, 0, 1 }, .{ 2, 0, 1 }, .{ 9, 0, 1 }, .{ 2, 2, 2 }, .{ 3, 0, 1 } };
    for ([_]bool{ true, false }) |indexed| {
        const options: Options = .{ .max_page_rows = 4, .page_version = .v2, .page_index = indexed, .dictionary = .off };
        var file = try File.from(writeLeaves, .{ @as([]const Node, &listSchema(.int32)), options, @as([]const ColumnChunk, &.{column}) });
        defer file.deinit();
        try file.expect(&.{column});
        var at: usize = 0;
        for (entries_nulls_and_rows) |counts| {
            const in_the_header = [_]u8{ 0x05, 0x02, 2 * counts[0], 0x05, 0x04, 2 * counts[1], 0x05, 0x06, 2 * counts[2] };
            at = std.mem.indexOfPos(u8, file.bytes, at, &in_the_header) orelse return error.TestUnexpectedResult;
        }
    }
}

test "[unit] - [writer pages]: a version 2 page that its codec does not make smaller is stored as it is" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(1);
    var noise: [700]i64 = undefined;
    prng.random().bytes(std.mem.asBytes(&noise));
    var sparse: [noise.len]?i64 = @splat(null);
    for (&sparse, noise, 0..) |*slot, value, i| if (i % 3 != 0) {
        slot.* = value;
    };
    const table: Table = try .of(arena.allocator(), .{ .nulls = &@as([noise.len]?i32, @splat(null)), .noise = &noise, .sparse = &sparse, .same = &@as([noise.len]i64, @splat(1 << 40)) });
    for ([_]Codec{ .snappy, .gzip, .brotli, .lz4_raw, .lz4, .zstd }) |codec| for ([_]Options{
        .{ .compression = codec, .max_page_rows = 300, .page_version = .v2, .dictionary = .off },
        .{ .compression = codec, .max_page_rows = 300, .page_version = .v2, .dictionary = .off, .encodings = .auto },
    }) |options| {
        var file = try File.holding(options, table);
        defer file.deinit();
        for (0..3) |column| try std.testing.expectEqual(file.chunk(column).total_uncompressed_size, file.chunk(column).total_compressed_size);
        if (options.encodings.integer == .plain) try std.testing.expect(file.chunk(3).total_compressed_size < file.chunk(3).total_uncompressed_size);
    };
}

test "[edge] - [writer pages]: a flat value may fill a page to its last byte and no further, open page or not" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const length = 4;
    const level_and_its_section = 1 + 9;
    const required = 64 - length;
    const nullable = required - level_and_its_section;
    const x = comptime support.repeat("x", 64);
    for ([_][2]usize{ .{ nullable, required }, .{ nullable + 1, required }, .{ nullable, required + 1 } }) |longest| for ([_]bool{ false, true }) |coalesce| {
        const table: Table = try .of(arena.allocator(), .{
            &[_]?[]const u8{ "a", x[0..30], x[0..longest[0]], "b", null, "c", "d", x[0..longest[0]] },
            &[_][]const u8{ "a", x[0..30], x[0..longest[1]], "b", "", "c", "d", x[0..longest[1]] },
        });
        const arguments = .{ table, Options{ .max_page_bytes = 64, .dictionary = .off, .coalesce_pages = coalesce } };
        if (longest[0] > nullable or longest[1] > required) {
            try std.testing.expectError(error.PageTooLarge, File.from(writeParts, arguments));
            continue;
        }
        var file = try File.from(writeParts, arguments);
        defer file.deinit();
        try file.expect(table.columns);
    };
}

test "[edge] - [writer pages]: a value of a list may fill a page to its last byte and no further, inside a long row too" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const level_sections = 8;
    const levels_and_length = 6 + 4;
    const fits = 64 - level_sections - levels_and_length;
    for ([_][]const usize{ &.{ 30, fits }, &.{ 30, fits + 1 }, &.{ 30, 30, 70 } }) |lengths| {
        const texts = try arena.allocator().alloc([]const u8, lengths.len);
        for (texts, lengths) |*text, length| text.* = (comptime support.repeat("x", 70))[0..length];
        var column = try columnOf(arena.allocator(), []const u8, texts);
        column.max_definition_level = 3;
        column.max_repetition_level = 1;
        column.element_definition_level = 2;
        column.row_count = 1;
        try column.def_levels.appendNTimes(arena.allocator(), 3, lengths.len);
        try column.rep_levels.appendNTimes(arena.allocator(), 1, lengths.len);
        column.rep_levels.items[0] = 0;
        const arguments = .{ @as([]const Node, &listSchema(.byte_array)), Options{ .max_page_bytes = 64, .dictionary = .off }, @as([]const ColumnChunk, &.{column}) };
        if (lengths[lengths.len - 1] > fits) {
            try std.testing.expectError(error.PageTooLarge, File.from(writeLeaves, arguments));
            continue;
        }
        var file = try File.from(writeLeaves, arguments);
        defer file.deinit();
        try file.expect(&.{column});
    }
}

test "[property] - [writer pages]: lists of any lengths read back, and each page holds what fits it" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    const random = prng.random();
    for (0..40) |_| {
        var lengths: [60]?usize = undefined;
        const rows = random.intRangeAtMost(usize, 1, lengths.len);
        for (lengths[0..rows]) |*length| length.* = if (random.uintLessThan(u8, 8) == 0) null else random.uintLessThan(usize, 20);
        const limit = random.intRangeAtMost(usize, 1, 30);
        const options: Options = .{ .max_page_rows = limit, .page_version = if (random.boolean()) .v1 else .v2, .dictionary = if (random.boolean()) .off else .all };
        const starts = try firstRows(arena.allocator(), try listsOf(arena.allocator(), lengths[0..rows]), options);
        for (starts, 0..) |start, i| {
            const end: usize = if (i + 1 < starts.len) @intCast(starts[i + 1]) else rows;
            var entries: usize = 0;
            for (lengths[@intCast(start)..end]) |length| entries += @max(length orelse 0, 1);
            try std.testing.expect(entries <= limit or end - @as(usize, @intCast(start)) == 1);
        }
    }
}

// --- Automatic encodings ---

const suited_rows = 3000;
const suited_page_rows = 1000;
const runs = 7;
const coins = 8;
const suited_encodings = [_]Encoding{ .delta_binary_packed, .plain, .plain, .byte_stream_split, .delta_byte_array, .delta_length_byte_array, .delta_byte_array, .rle, .plain };

fn suitedWith(changes: []const struct { usize, Encoding }) [suited_encodings.len]Encoding {
    var encodings = suited_encodings;
    for (changes) |change| encodings[change[0]] = change[1];
    return encodings;
}

fn suitedTable(arena: std.mem.Allocator, count: usize) !Table {
    const rising = try arena.alloc(i64, count);
    const noise = try arena.alloc(i64, count);
    const drawn = try arena.alloc(i64, count);
    const measured = try arena.alloc(f64, count);
    const sorted = try arena.alloc([]const u8, count);
    const words = try arena.alloc([]const u8, count);
    const keys = try arena.alloc([16]u8, count);
    const steady = try arena.alloc(bool, count);
    const tossed = try arena.alloc(bool, count);
    var prng = std.Random.DefaultPrng.init(1);
    const random = prng.random();
    var time: i64 = 1_700_000_000_000;
    for (0..count) |i| {
        time += random.intRangeAtMost(i64, 900, 1100);
        rising[i] = time;
        noise[i] = random.int(i64);
        drawn[i] = @as(i64, 1) << random.uintLessThan(u6, 60);
        measured[i] = 400 + random.float(f64);
        sorted[i] = try std.fmt.allocPrint(arena, "sample/run-{d:0>7}/scan-{d:0>7}", .{ i / 100, i });
        const word = try arena.alloc(u8, random.intRangeAtMost(usize, 4, 12));
        for (word) |*letter| letter.* = random.int(u7);
        words[i] = word;
        std.mem.writeInt(u128, &keys[i], 1 << 90 | @as(u128, i) << 24 | random.int(u24), .big);
        steady[i] = i / 500 % 2 == 0;
        tossed[i] = random.boolean();
    }
    return .of(arena, .{ .rising = rising, .noise = noise, .drawn = drawn, .measured = measured, .sorted = sorted, .words = words, .keys = keys, .runs = steady, .coins = tossed });
}

test "[unit] - [auto encodings]: a chunk has the encoding that suits its values, whatever the codec" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try suitedTable(arena.allocator(), suited_rows);
    const Case = struct { options: Options, encodings: [suited_encodings.len]Encoding };
    for ([_]Case{
        .{ .options = .{ .compression = .lz4_raw }, .encodings = suitedWith(&.{.{ 2, .rle_dictionary }}) },
        .{ .options = .{ .compression = .zstd, .page_version = .v2 }, .encodings = suitedWith(&.{.{ 2, .rle_dictionary }}) },
        .{ .options = .{ .compression = .uncompressed }, .encodings = suitedWith(&.{ .{ 2, .rle_dictionary }, .{ 3, .plain } }) },
        .{ .options = .{ .compression = .lz4_raw, .dictionary = .off }, .encodings = suited_encodings },
        .{ .options = .{ .compression = .zstd, .page_version = .v2, .dictionary = .off }, .encodings = suited_encodings },
    }) |case| {
        var options = case.options;
        options.encodings = .auto;
        options.max_page_rows = suited_page_rows;
        var file = try File.holding(options, table);
        defer file.deinit();
        try file.expectEncodings(&case.encodings);
        try std.testing.expect(2 * file.chunk(runs).total_uncompressed_size < file.chunk(coins).total_uncompressed_size);
    }
}

test "[unit] - [auto encodings]: only the types that are asked for are tried" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try suitedTable(arena.allocator(), suited_rows);
    var some = try File.holding(.{ .dictionary = .off, .max_page_rows = suited_page_rows, .encodings = .{ .integer = .auto, .float = .byte_stream_split }, .columns = &.{.{ .path = "keys", .encoding = .byte_stream_split }} }, table);
    defer some.deinit();
    try some.expectEncodings(&.{ .delta_binary_packed, .plain, .plain, .byte_stream_split, .plain, .plain, .byte_stream_split, .plain, .plain });
    var named = try File.holding(.{ .dictionary = .off, .max_page_rows = suited_page_rows, .encodings = .auto, .columns = &.{ .{ .path = "rising", .encoding = .plain }, .{ .path = "runs", .encoding = .plain } } }, table);
    defer named.deinit();
    try named.expectEncodings(&suitedWith(&.{ .{ 0, .plain }, .{ runs, .plain } }));
    try std.testing.expect(2 * named.chunk(runs).total_uncompressed_size > named.chunk(coins).total_uncompressed_size);
}

test "[unit] - [auto encodings]: the page after a dictionary's end settles the encoding" {
    var prng = std.Random.DefaultPrng.init(2);
    var values: [suited_rows]i64 = undefined;
    for (&values, 0..) |*value, i| {
        value.* = if (i < suited_page_rows) @as(i64, prng.random().uintLessThan(u32, 100)) * 1_000_003 else @intCast(i * 1000 + prng.random().uintLessThan(usize, 300));
    }
    for ([_]Policy{ .auto, .all }) |policy| {
        var file = try File.of(.{ .dictionary = policy, .max_dictionary_page_bytes = 4000, .max_page_rows = suited_page_rows, .encodings = .auto }, .{&values});
        defer file.deinit();
        try std.testing.expect(file.chunk(0).encodings.has(.rle_dictionary) and file.chunk(0).encodings.has(.delta_binary_packed));
    }
}

test "[edge] - [auto encodings]: small pages are PLAIN until one tells enough, or the chunk ends" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const small = try suitedTable(arena.allocator(), 120);
    const expected = suitedWith(&.{.{ 3, .plain }});
    for ([_]usize{ 1000, 50 }) |page_rows| {
        var file = try File.holding(.{ .compression = .uncompressed, .dictionary = .off, .encodings = .auto, .max_page_rows = page_rows }, small);
        defer file.deinit();
        var plain = try File.holding(.{ .compression = .uncompressed, .dictionary = .off, .max_page_rows = page_rows }, small);
        defer plain.deinit();
        for (expected, 0..) |encoding, column| try std.testing.expect(file.chunk(column).encodings.has(encoding));
        try std.testing.expect(file.bytes.len < plain.bytes.len);
    }
    var of_unknown_length = try File.from(writeBuffered, .{ small, BufferedOptions{ .writer = .{ .compression = .uncompressed, .dictionary = .off, .encodings = .auto } }, @as([]const usize, &.{120}) });
    defer of_unknown_length.deinit();
    try of_unknown_length.expectEncodings(&expected);
    try of_unknown_length.expect(small.columns);

    var nulls = try File.of(.{ .encodings = .auto }, .{&@as([300]?i64, @splat(null))});
    defer nulls.deinit();
    try std.testing.expect(!nulls.chunk(0).encodings.has(.delta_binary_packed));
}

test "[unit] - [auto encodings]: seven row groups go by what one before them showed" {
    const rows = 1000;
    const groups = 10;
    const none: [groups]bool = @splat(false);
    const late = @as([8]bool, @splat(false)) ++ @as([2]bool, @splat(true));
    const first = [1]bool{true} ++ @as([9]bool, @splat(false));
    const Kind = enum { random, drawn, rising };
    var prng = std.Random.DefaultPrng.init(3);
    const random = prng.random();
    for ([_]struct { first: Kind, others: Kind, dictionaries: [groups]bool, deltas: [groups]bool }{
        .{ .first = .random, .others = .rising, .dictionaries = none, .deltas = late },
        .{ .first = .random, .others = .drawn, .dictionaries = late, .deltas = none },
        .{ .first = .drawn, .others = .random, .dictionaries = first, .deltas = none },
    }) |case| {
        var arena: std.heap.ArenaAllocator = .init(gpa);
        defer arena.deinit();
        var values: [groups * rows]i64 = undefined;
        for (&values, 0..) |*value, i| value.* = switch (if (i < rows) case.first else case.others) {
            .random => random.int(i64),
            .drawn => @as(i64, random.uintLessThan(u8, 20)) * 0x123456789abcd,
            .rising => @intCast(1_000_000 * (i % rows) + random.uintLessThan(usize, 1000)),
        };
        const table: Table = try .of(arena.allocator(), .{&values});
        var direct = try File.from(Table.write, .{ table, Options{ .encodings = .auto }, @as(usize, rows) });
        defer direct.deinit();
        var buffered = try File.from(writeBuffered, .{ table, BufferedOptions{ .writer = .{ .encodings = .auto }, .max_group_rows = rows }, @as([]const usize, &@as([groups]usize, @splat(rows))) });
        defer buffered.deinit();
        for ([_]*File{ &direct, &buffered }) |file| {
            try file.expect(table.columns);
            try std.testing.expectEqual(@as(usize, groups), file.reader.metadata.row_groups.len);
            for (file.reader.metadata.row_groups, case.dictionaries, case.deltas) |group, dictionary, delta| {
                try std.testing.expectEqual(dictionary, group.columns[0].dictionary_page_offset != null);
                try std.testing.expectEqual(delta, group.columns[0].encodings.has(.delta_binary_packed));
            }
        }
    }
}

test "[failure] - [auto encodings]: frees partial state on allocation failure" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try suitedTable(arena.allocator(), 280);
    for (0..table.columns.len) |i| try sweep(Table.write, .{ table.part(i, i + 1), Options{ .compression = .snappy, .encodings = .auto, .max_page_rows = 260 }, Table.one_group });
}

// --- Automatic dictionaries ---

const number_rows = 40_000;

fn numberTable(arena: std.mem.Allocator) !Table {
    var prng = std.Random.DefaultPrng.init(1);
    const random = prng.random();
    var pool: [9000]i64 = undefined;
    random.bytes(std.mem.sliceAsBytes(&pool));
    const distinct = try arena.alloc(i64, number_rows);
    const few = try arena.alloc(i64, number_rows);
    const drawn = try arena.alloc(i64, number_rows);
    const turning = try arena.alloc(i64, number_rows);
    for (0..number_rows) |i| {
        distinct[i] = random.int(i64);
        few[i] = pool[random.uintLessThan(usize, 100)];
        drawn[i] = pool[random.uintLessThan(usize, pool.len)];
        turning[i] = if (i < 12_000) pool[random.uintLessThan(usize, 100)] else random.int(i64);
    }
    return .of(arena, .{ .distinct = distinct, .few = few, .drawn = drawn, .turning = turning });
}

test "[unit] - [auto dictionary]: a chunk is about as small as the smaller of both forms" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try numberTable(arena.allocator());
    const defaults: Options = .{};
    try std.testing.expectEqual(.auto, defaults.dictionary);
    for ([_]Codec{ .uncompressed, .snappy, .zstd }) |codec| {
        var sizes: [3][4]i64 = undefined;
        for ([_]Policy{ .off, .all, .auto }, &sizes) |policy, *of_policy| {
            var file = try File.holding(.{ .compression = codec, .dictionary = policy }, table);
            defer file.deinit();
            for (of_policy, 0..) |*size, column| size.* = file.chunk(column).total_compressed_size;
            if (policy == .auto) for ([_]bool{ false, true, true, true }, 0..) |dictionary, column| {
                try std.testing.expectEqual(dictionary, file.chunk(column).dictionary_page_offset != null);
                try std.testing.expectEqual(dictionary, file.chunk(column).encodings.has(.rle_dictionary));
            };
        }
        const off, const all, const auto = sizes;
        try std.testing.expectEqual(off[0], auto[0]);
        try std.testing.expectEqual(all[1], auto[1]);
        try std.testing.expectEqual(all[2], auto[2]);
        try std.testing.expect(auto[3] < all[3]);
        try std.testing.expect(@divFloor(auto[3] * 100, @min(off[3], all[3])) <= 105);
    }
}

fn numberedTexts(arena: std.mem.Allocator, rows: usize, distinct: usize) ![]const []const u8 {
    const texts = try arena.alloc([]const u8, rows);
    for (texts, 0..) |*text, i| text.* = try std.fmt.allocPrint(arena, "text {d}", .{i % distinct});
    return texts;
}

test "[unit] - [auto dictionary]: a chunk of one page has the smaller form, byte arrays too" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    for ([_]usize{ 40, 3 }, [_]bool{ false, true }) |distinct, dictionary| {
        var file = try File.of(.{ .dictionary = .auto }, .{try numberedTexts(arena.allocator(), 40, distinct)});
        defer file.deinit();
        try std.testing.expectEqual(dictionary, file.chunk(0).dictionary_page_offset != null);
    }
}

test "[unit] - [auto dictionary]: a column's own setting comes before the policy" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = (try numberTable(arena.allocator())).part(0, 2);
    var file = try File.holding(.{ .dictionary = .auto, .columns = &.{ .{ .path = "distinct", .dictionary = true }, .{ .path = "few", .dictionary = false } } }, table);
    defer file.deinit();
    try std.testing.expect(file.chunk(0).dictionary_page_offset != null and file.chunk(1).dictionary_page_offset == null);
}

test "[unit] - [auto dictionary]: the other form is the encoding that the column has without one" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = (try numberTable(arena.allocator())).part(0, 2);
    const steps = std.mem.bytesAsSlice(i64, table.columns[0].value_bytes.items);
    for (steps, 0..) |*step, i| step.* = @intCast(i / 4);
    for ([_]zparq.writer.IntegerEncoding{ .plain, .delta_binary_packed }, [_]Encoding{ .rle_dictionary, .delta_binary_packed }) |integer, encoding| {
        var file = try File.holding(.{ .compression = .uncompressed, .encodings = .{ .integer = integer } }, table);
        defer file.deinit();
        try file.expectEncodings(&.{ encoding, .rle_dictionary });
    }
}

test "[unit] - [auto dictionary]: pages do not wait for a dictionary that the chunk does without" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = (try numberTable(arena.allocator())).part(0, 1);
    for ([_]Policy{ .all, .auto }, [_]bool{ true, false }) |policy, waits| {
        var output: Allocating = .init(gpa);
        defer output.deinit();
        var writer = try Writer.init(gpa, &output.writer, table.fields, .{ .compression = .uncompressed, .dictionary = policy });
        defer writer.deinit();
        try writer.beginRowGroup(number_rows);
        try writer.appendColumn(whole(&table.columns[0]));
        try std.testing.expectEqual(waits, output.written().len < 8 * number_rows);
    }
}

test "[failure] - [auto dictionary]: frees partial state on allocation failure" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    for ([_]usize{ 600, 40 }) |distinct| {
        const texts = try numberedTexts(arena.allocator(), 600, distinct);
        const table: Table = try .of(arena.allocator(), .{ texts, texts });
        const arguments = .{ table, BufferedOptions{ .writer = .{ .dictionary = .auto, .compression = .snappy, .max_page_rows = 300 } }, @as([]const usize, &.{600}) };
        try sweep(writeBuffered, arguments);
        var file = try File.from(writeBuffered, arguments);
        defer file.deinit();
        try file.expect(table.columns);
    }
}
