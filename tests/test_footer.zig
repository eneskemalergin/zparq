//! Finding and parsing a footer through the open functions. The expected metadata is what PyArrow
//! reports for the fixtures that `tools/fixtures.py` writes.
//!
//! Some tests change one number of a footer in place, and a constant names its byte.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("support.zig");

const flat_plain = support.fixtures.flat_plain;
const nested = support.fixtures.nested;

test "[integration] - [footer]: reads the schema and chunk metadata PyArrow wrote" {
    var reader = try zparq.openBuffer(std.testing.allocator, flat_plain, .{});
    defer reader.deinit();
    const meta = reader.metadata;

    try std.testing.expectEqual(@as(i64, 8), meta.num_rows);
    try std.testing.expectEqual(@as(usize, 1), meta.row_groups.len);
    try std.testing.expectEqualStrings("parquet-cpp-arrow version 25.0.1", meta.created_by.?);
    try std.testing.expect(!meta.encrypted);

    const Expected = struct {
        name: []const u8,
        physical_type: zparq.PhysicalType,
        data_page_offset: i64,
        total_compressed_size: i64,
        null_count: i64,
    };
    const expected = [_]Expected{
        .{ .name = "b", .physical_type = .boolean, .data_page_offset = 4, .total_compressed_size = 42, .null_count = 2 },
        .{ .name = "i32", .physical_type = .int32, .data_page_offset = 46, .total_compressed_size = 85, .null_count = 0 },
        .{ .name = "i64", .physical_type = .int64, .data_page_offset = 131, .total_compressed_size = 117, .null_count = 2 },
        .{ .name = "f32", .physical_type = .float, .data_page_offset = 248, .total_compressed_size = 81, .null_count = 1 },
        .{ .name = "f64", .physical_type = .double, .data_page_offset = 329, .total_compressed_size = 117, .null_count = 2 },
        .{ .name = "s", .physical_type = .byte_array, .data_page_offset = 446, .total_compressed_size = 117, .null_count = 2 },
        .{ .name = "flba", .physical_type = .fixed_len_byte_array, .data_page_offset = 563, .total_compressed_size = 65, .null_count = 2 },
    };
    try std.testing.expectEqual(expected.len, meta.columns.len);
    for (expected, meta.columns, meta.row_groups[0].columns) |want, column, chunk| {
        try std.testing.expectEqual(@as(usize, 1), column.path.len);
        try std.testing.expectEqualStrings(want.name, column.path[0]);
        try std.testing.expectEqual(want.physical_type, column.physical_type);
        try std.testing.expectEqual(@as(u16, 1), column.max_definition_level);
        try std.testing.expectEqual(@as(u16, 0), column.max_repetition_level);
        try std.testing.expect(chunk.has_metadata);
        try std.testing.expectEqual(want.physical_type, chunk.physical_type);
        try std.testing.expectEqual(zparq.Codec.uncompressed, chunk.codec);
        try std.testing.expectEqual(@as(i64, 8), chunk.num_values);
        try std.testing.expectEqual(want.data_page_offset, chunk.data_page_offset);
        try std.testing.expectEqual(want.total_compressed_size, chunk.total_compressed_size);
        try std.testing.expectEqual(@as(?i64, null), chunk.dictionary_page_offset);
        try std.testing.expect(chunk.encodings.has(.plain) and chunk.encodings.has(.rle));
        try std.testing.expect(!chunk.encodings.has(.rle_dictionary));
        try std.testing.expectEqual(@as(?i64, want.null_count), chunk.statistics.?.null_count);
    }

    const flba = meta.columns[6];
    try std.testing.expectEqual(@as(i32, 4), flba.type_length);
    const string_node = meta.schema[meta.columns[5].node];
    try std.testing.expectEqual(zparq.LogicalType.string, string_node.logical_type.?);
    try std.testing.expectEqualStrings("été", meta.row_groups[0].columns[5].statistics.?.max_value.?);
    try std.testing.expectEqual(@as(?usize, 3), reader.findColumn("f32"));
    try std.testing.expectEqual(@as(?usize, null), reader.findColumn("f3"));
}

test "[integration] - [footer]: derives nested paths and level maxima" {
    var reader = try zparq.openBuffer(std.testing.allocator, nested, .{});
    defer reader.deinit();
    const columns = reader.metadata.columns;

    try std.testing.expectEqual(@as(usize, 3), columns.len);
    try std.testing.expectEqual(@as(?usize, 0), reader.findColumn("list_i32.list.element"));
    try std.testing.expectEqual(@as(?usize, 1), reader.findColumn("point.x"));
    try std.testing.expectEqual(@as(?usize, 2), reader.findColumn("point.y"));
    try std.testing.expectEqual(@as(?usize, null), reader.findColumn("point"));
    try std.testing.expectEqual(@as(u16, 3), columns[0].max_definition_level);
    try std.testing.expectEqual(@as(u16, 1), columns[0].max_repetition_level);
    try std.testing.expectEqual(@as(u16, 2), columns[1].max_definition_level);
    try std.testing.expectEqual(@as(u16, 0), columns[1].max_repetition_level);
    try std.testing.expectEqualSlices(u16, &.{2}, columns[0].list_definition_levels);
    try std.testing.expectEqualSlices(u16, &.{}, columns[1].list_definition_levels);
    try std.testing.expectEqual(@as(i64, 7), reader.metadata.row_groups[0].columns[0].num_values);
    try std.testing.expectEqual(zparq.LogicalType.list, reader.metadata.schema[1].logical_type.?);
}

test "[integration] - [footer]: gives the definition level of each list a leaf is in" {
    var reader = try zparq.openBuffer(std.testing.allocator, support.fixtures.case_types, .{});
    defer reader.deinit();
    const leaf = reader.findColumn("groups.key_value.value.list.element").?;
    try std.testing.expectEqualSlices(u16, &.{ 2, 4 }, reader.metadata.columns[leaf].list_definition_levels);
}

test "[unit] - [footer]: finds top-level fields by name and skips nested names" {
    var reader = try zparq.openBuffer(std.testing.allocator, nested, .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(?usize, 0), reader.fieldIndex("list_i32"));
    try std.testing.expectEqual(@as(?usize, 1), reader.fieldIndex("point"));
    for ([_][]const u8{ "list", "element", "x", "point.x", "missing", "" }) |name| {
        try std.testing.expectEqual(@as(?usize, null), reader.fieldIndex(name));
    }
}

test "[failure] - [footer]: rejects missing or wrong magic and impossible footer lengths" {
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.Truncated, zparq.openBuffer(gpa, "", .{}));
    try std.testing.expectError(error.Truncated, zparq.openBuffer(gpa, "PAR1", .{}));
    try std.testing.expectError(error.Truncated, zparq.openBuffer(gpa, "PAR1PAR1", .{}));

    var copy: [flat_plain.len]u8 = flat_plain.*;
    copy[copy.len - 1] = 'X';
    try std.testing.expectError(error.InvalidMagic, zparq.openBuffer(gpa, &copy, .{}));
    @memcpy(copy[copy.len - 4 ..], "PARE");
    try std.testing.expectError(error.Encrypted, zparq.openBuffer(gpa, &copy, .{}));

    copy = flat_plain.*;
    copy[0] = 'Q';
    try std.testing.expectError(error.InvalidMagic, zparq.openBuffer(gpa, &copy, .{}));

    copy = flat_plain.*;
    const footer_len = std.mem.readInt(u32, copy[copy.len - 8 ..][0..4], .little);
    const longest = copy.len - 12;
    std.mem.writeInt(u32, copy[copy.len - 8 ..][0..4], @intCast(longest + 1), .little);
    try std.testing.expectError(error.Truncated, zparq.openBuffer(gpa, &copy, .{}));
    std.mem.writeInt(u32, copy[copy.len - 8 ..][0..4], @intCast(longest), .little);
    try std.testing.expectError(error.InvalidThrift, zparq.openBuffer(gpa, &copy, .{}));
    std.mem.writeInt(u32, copy[copy.len - 8 ..][0..4], footer_len, .little);
    var reader = try zparq.openBuffer(gpa, &copy, .{});
    reader.deinit();
}

test "[failure] - [footer]: every truncation of the footer bytes returns an error" {
    const footer_len = std.mem.readInt(u32, flat_plain[flat_plain.len - 8 ..][0..4], .little);
    const footer_start = flat_plain.len - 8 - footer_len;
    var buffer: [flat_plain.len]u8 = undefined;
    for (1..footer_len) |cut| {
        buffer = flat_plain.*;
        std.mem.writeInt(u32, buffer[buffer.len - 8 ..][0..4], @intCast(footer_len - cut), .little);
        if (zparq.openBuffer(std.testing.allocator, &buffer, .{})) |opened| {
            var reader = opened;
            reader.deinit();
            return error.TestUnexpectedResult;
        } else |err| try std.testing.expect(err == error.InvalidMetadata or err == error.InvalidThrift);

        const tail_cut = footer_start + footer_len - cut;
        var shortened: [flat_plain.len]u8 = undefined;
        @memcpy(shortened[0..tail_cut], flat_plain[0..tail_cut]);
        std.mem.writeInt(u32, shortened[tail_cut..][0..4], @intCast(footer_len - cut), .little);
        @memcpy(shortened[tail_cut + 4 ..][0..4], "PAR1");
        if (zparq.openBuffer(std.testing.allocator, shortened[0 .. tail_cut + 8], .{})) |opened| {
            var reader = opened;
            reader.deinit();
            return error.TestUnexpectedResult;
        } else |err| try std.testing.expectEqual(error.InvalidThrift, err);
    }
}

fn openAndClose(gpa: std.mem.Allocator, bytes: []const u8) !void {
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    reader.deinit();
}

test "[integration] - [footer]: openFile reads the same metadata with positional reads" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    try tmp.dir.writeFile(io, .{ .sub_path = "nested.parquet", .data = nested });
    const file = try tmp.dir.openFile(io, "nested.parquet", .{});
    defer file.close(io);

    var reader = try zparq.openFile(std.testing.allocator, io, file, .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 3), reader.metadata.columns.len);
    try std.testing.expectEqual(@as(i64, 4), reader.metadata.num_rows);
}

test "[integration] - [footer]: accepts row groups before the schema" {
    const version_1 = [_]u8{ 0x15, 2 };
    const no_row_groups = [_]u8{ 0x39, 0x0c };
    const schema_of_two_nodes = [_]u8{ 0x09, 4, 0x2c };
    const root = [_]u8{ 0x48, 1, 'r', 0x15, 2, 0 };
    const required_int32_x = [_]u8{ 0x15, 2, 0x25, 0, 0x18, 1, 'x', 0 };
    const no_rows = [_]u8{ 0x16, 0, 0 };
    const footer = version_1 ++ no_row_groups ++ schema_of_two_nodes ++ root ++ required_int32_x ++ no_rows;
    var bytes: [12 + footer.len]u8 = undefined;
    @memcpy(bytes[0..4], "PAR1");
    @memcpy(bytes[4..][0..footer.len], &footer);
    std.mem.writeInt(u32, bytes[4 + footer.len ..][0..4], footer.len, .little);
    @memcpy(bytes[8 + footer.len ..], "PAR1");
    var reader = try zparq.openBuffer(std.testing.allocator, &bytes, .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 0), reader.metadata.num_rows);
    try std.testing.expectEqual(@as(usize, 0), reader.metadata.row_groups.len);
    try std.testing.expectEqual(@as(?usize, 0), reader.findColumn("x"));
    try std.testing.checkAllAllocationFailures(std.testing.allocator, openAndClose, .{@as([]const u8, &bytes)});
}

test "[failure] - [footer]: rejects a column chunk with values and a zero declared size" {
    var bytes: [support.fixtures.snappy_v1.len]u8 = support.fixtures.snappy_v1.*;
    const declared_size_of_b = 729;
    try std.testing.expectEqual(@as(u8, 2 * 49), bytes[declared_size_of_b]);
    bytes[declared_size_of_b] = 0;
    try std.testing.expectError(error.InvalidMetadata, zparq.openBuffer(std.testing.allocator, &bytes, .{}));
}

test "[integration] - [footer]: a wrong file row count reads as the sum of the row groups" {
    var bytes: [support.fixtures.flat_plain.len]u8 = support.fixtures.flat_plain.*;
    const rows_of_the_file = 721;
    try std.testing.expectEqual(@as(u8, 2 * 8), bytes[rows_of_the_file]);
    bytes[rows_of_the_file] = 2 * 7;
    var reader = try zparq.openBuffer(std.testing.allocator, &bytes, .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 8), reader.metadata.num_rows);
    var batch = try reader.readColumn(std.testing.allocator, 0, 1, .{});
    defer batch.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 8), batch.rowCount());
}

test "[failure] - [footer]: frees partial state on every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, openAndClose, .{@as([]const u8, flat_plain)});
    try std.testing.checkAllAllocationFailures(std.testing.allocator, openAndClose, .{@as([]const u8, nested)});
}

test "[failure] - [footer]: a schema deeper than the given nesting is refused" {
    const depth_of_its_list = 3;
    try std.testing.expectError(error.SchemaTooDeep, zparq.openBuffer(std.testing.allocator, nested, .{ .max_nesting = depth_of_its_list - 1 }));
    var reader = try zparq.openBuffer(std.testing.allocator, nested, .{ .max_nesting = depth_of_its_list });
    reader.deinit();
}

test "[failure] - [footer]: a list that states more entries than its bytes can hold is refused before it is set aside" {
    const least_schema_element = [_]u8{ 0x48, 0x00, 0x00 };
    const elements = 40;
    const states_one_more = [_]u8{ 0x29, 0xfc, elements + 1 };
    const footer = states_one_more ++ comptime support.repeat(&least_schema_element, elements);
    const file = "PAR1" ++ footer ++ std.mem.toBytes(std.mem.nativeToLittle(u32, footer.len)) ++ "PAR1";
    var counting: std.testing.FailingAllocator = .init(std.testing.allocator, .{});
    try std.testing.expectError(error.InvalidThrift, zparq.openBuffer(counting.allocator(), file, .{}));
    try std.testing.expectEqual(0, counting.allocated_bytes);
}

fn expectErrorMembers(comptime Set: type, names: []const []const u8) !void {
    const members = support.errorNames(Set) orelse return error.TestUnexpectedResult;
    for (names) |name| {
        for (members) |member| {
            if (std.mem.eql(u8, member, name)) break;
        } else {
            std.debug.print("{s} has no member {s}\n", .{ @typeName(Set), name });
            return error.TestUnexpectedResult;
        }
    }
}

test "[unit] - [public API]: each error set names the errors the API reference lists" {
    try expectErrorMembers(zparq.OpenError, &.{ "InvalidMagic", "Truncated", "Encrypted", "SchemaTooDeep" });
    try expectErrorMembers(zparq.ReadError, &.{ "RowGroupOutOfRange", "ColumnOutOfRange", "InvalidMetadata", "ChunkTooLarge", "DecompressedSizeMismatch" });
    try expectErrorMembers(zparq.CursorError, &.{ "InvalidOptions", "UnsupportedNesting", "CursorFailed" });
    try expectErrorMembers(zparq.RecordBatchError, &.{ "InvalidOptions", "RowOutOfRange", "InvalidPredicate", "DictionaryUnsupported", "ViewUnsupported" });
    try expectErrorMembers(zparq.arrow.Error, &.{ "DenseLayout", "UnsupportedNesting", "UnsupportedType" });
    try expectErrorMembers(zparq.writer.WriteError, &.{ "InvalidSchema", "InvalidOptions", "InvalidState", "PageTooLarge", "FooterTooLarge" });
    try expectErrorMembers(zparq.writer.BufferedWriteError, &.{ "InvalidOptions", "InvalidBatch" });
    try expectErrorMembers(zparq.writer.RecordWriteError, &.{ "InvalidArray", "UnsupportedType", "StreamFailed" });
}

fn damageFooter(_: void, smith: *std.testing.Smith) anyerror!void {
    var copy = nested[0..nested.len].*;
    const len = std.mem.readInt(u32, copy[copy.len - 8 ..][0..4], .little);
    const footer = copy[copy.len - 8 - len .. copy.len - 8];
    for (0..smith.valueRangeAtMost(u8, 0, 4)) |_| {
        footer[smith.valueRangeLessThan(u32, 0, @intCast(footer.len))] = smith.value(u8);
    }
    var reader = zparq.openBuffer(std.testing.allocator, &copy, .{}) catch return;
    reader.deinit();
}

test "[fuzz] - [footer]: damaged footers open or fail with a named error without a crash" {
    try std.testing.fuzz({}, damageFooter, .{
        .corpus = &.{ "", "\x00\x01\x02\x03", "\xff\xfe\x00\x00\x10\x20\x30\x40" },
    });
}
