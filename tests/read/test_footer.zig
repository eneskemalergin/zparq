//! Footer location and `FileMetaData` parsing through the public open
//! functions. Expected values are the metadata PyArrow 25.0.1 reports for the
//! fixtures written by `tools/fixtures.py`.

const std = @import("std");

const zparq = @import("zparq");
const support = @import("../support.zig");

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
    // optional list, repeated group, optional element.
    try std.testing.expectEqual(@as(u16, 3), columns[0].max_definition_level);
    try std.testing.expectEqual(@as(u16, 1), columns[0].max_repetition_level);
    // optional struct, optional field.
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
    // An optional map of required keys to optional lists of optional elements.
    const leaf = reader.findColumn("groups.key_value.value.list.element").?;
    try std.testing.expectEqualSlices(u16, &.{ 2, 4 }, reader.metadata.columns[leaf].list_definition_levels);
}

test "[unit] - [footer]: finds top-level fields by name and skips nested names" {
    var reader = try zparq.openBuffer(std.testing.allocator, nested, .{});
    defer reader.deinit();
    // Top-level fields `list_i32` (a three-level list: group, repeated `list`,
    // leaf `element`) and `point` (a struct of `x` and `y`).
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
    std.mem.writeInt(u32, copy[copy.len - 8 ..][0..4], @intCast(copy.len - 11), .little);
    try std.testing.expectError(error.Truncated, zparq.openBuffer(gpa, &copy, .{}));
    // The longest legal footer starts at the first page header. Its field 2 is
    // an i32 where FileMetaData's schema list belongs, which is malformed.
    std.mem.writeInt(u32, copy[copy.len - 8 ..][0..4], @intCast(copy.len - 12), .little);
    try std.testing.expectError(error.InvalidThrift, zparq.openBuffer(gpa, &copy, .{}));
    std.mem.writeInt(u32, copy[copy.len - 8 ..][0..4], footer_len, .little);
    try std.testing.expectError(error.FooterTooLarge, zparq.openBuffer(gpa, &copy, .{ .max_footer_bytes = footer_len - 1 }));
    var reader = try zparq.openBuffer(gpa, &copy, .{ .max_footer_bytes = footer_len });
    reader.deinit();
}

test "[failure] - [footer]: every truncation of the footer bytes returns an error" {
    const footer_len = std.mem.readInt(u32, flat_plain[flat_plain.len - 8 ..][0..4], .little);
    const footer_start = flat_plain.len - 8 - footer_len;
    // Shorten the declared footer from the front, so parsing starts inside
    // it, and from the back, so parsing runs out of bytes.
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
    // Compact fields: version=1, empty row groups, schema(root, required
    // INT32 x), num_rows=0. Schema uses a long field id after row groups.
    const footer = [_]u8{
        0x15, 2,    0x39, 0x0c, 0x09, 4,   0x2c,
        0x48, 1,    'r',  0x15, 2,    0,   0x15,
        2,    0x25, 0,    0x18, 1,    'x', 0,
        0x16, 0,    0,
    };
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
    // Byte 729 of snappy_v1.parquet is column `b`'s total_compressed_size (49).
    // Zeroed, the footer declares an empty chunk for 8 values. parquet-rs and
    // PyArrow read no rows of `b`; zparq refuses the file at open.
    var bytes: [support.fixtures.snappy_v1.len]u8 = support.fixtures.snappy_v1.*;
    try std.testing.expectEqual(@as(u8, 0x62), bytes[729]);
    bytes[729] = 0;
    try std.testing.expectError(error.InvalidMetadata, zparq.openBuffer(std.testing.allocator, &bytes, .{}));
}

test "[integration] - [footer]: a wrong file row count reads as the sum of the row groups" {
    // Byte 721 of flat_plain.parquet is the file's num_rows (8). Declared as 7, the
    // footer disagrees with its one row group, which holds 8 rows and reads whole.
    var bytes: [support.fixtures.flat_plain.len]u8 = support.fixtures.flat_plain.*;
    try std.testing.expectEqual(@as(u8, 0x10), bytes[721]);
    bytes[721] = 0x0e;
    var reader = try zparq.openBuffer(std.testing.allocator, &bytes, .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 8), reader.metadata.num_rows);
    var batch = try reader.readColumn(std.testing.allocator, 0, 1, .{});
    defer batch.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 8), batch.rowCount());
}

test "[failure] - [schema]: refuses a nesting depth past the limit" {
    // A chain of one-child groups above one leaf. The leaf sits at depth 63 in the
    // first schema and at depth 64 in the second, and the limit is 64 levels.
    const root: zparq.metadata.SchemaNode = .{ .name = "schema", .num_children = 1 };
    const group: zparq.metadata.SchemaNode = .{ .name = "g", .num_children = 1, .repetition = .required };
    const leaf: zparq.metadata.SchemaNode = .{ .name = "x", .physical_type = .int32, .repetition = .required };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var shallow = [_]zparq.metadata.SchemaNode{root} ++ @as([63]zparq.metadata.SchemaNode, @splat(group)) ++ [_]zparq.metadata.SchemaNode{leaf};
    _ = try zparq.metadata.buildColumns(arena.allocator(), &shallow, .{});
    var deep = [_]zparq.metadata.SchemaNode{root} ++ @as([64]zparq.metadata.SchemaNode, @splat(group)) ++ [_]zparq.metadata.SchemaNode{leaf};
    try std.testing.expectError(error.SchemaTooDeep, zparq.metadata.buildColumns(arena.allocator(), &deep, .{}));
}

test "[failure] - [footer]: frees partial state on every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, openAndClose, .{@as([]const u8, flat_plain)});
    try std.testing.checkAllAllocationFailures(std.testing.allocator, openAndClose, .{@as([]const u8, nested)});
}

test "[failure] - [footer]: refuses parsed metadata past its budget" {
    // A 64-byte budget cannot hold the nested schema's tables, and the default
    // budget reads the same bytes.
    var options: zparq.ReaderOptions = .{ .limits = .{ .max_metadata_bytes = 64 } };
    try std.testing.expectError(error.MetadataTooLarge, zparq.openBuffer(std.testing.allocator, nested, options));
    options.limits = .{};
    var reader = try zparq.openBuffer(std.testing.allocator, nested, options);
    reader.deinit();
}

/// Checks that the error set `Set` has a member for each of `names`.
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

test "[unit] - [public API]: the open and read error sets name the errors the API reference lists" {
    try expectErrorMembers(zparq.OpenError, &.{ "InvalidMagic", "Truncated", "Encrypted", "FooterTooLarge" });
    try expectErrorMembers(zparq.ReadError, &.{ "RowGroupOutOfRange", "ColumnOutOfRange", "InvalidMetadata", "ChunkTooLarge", "IndexTooLarge" });
}

/// The footer bytes of a Parquet file, found from its trailing length.
fn footerOf(comptime file: []const u8) []const u8 {
    const len = std.mem.readInt(u32, file[file.len - 8 ..][0..4], .little);
    return file[file.len - 8 - len .. file.len - 8];
}

const FooterSeed = struct { footer: []const u8 };

fn damageFooter(seed: FooterSeed, smith: *std.testing.Smith) anyerror!void {
    var copy: [4096]u8 = undefined;
    const footer = copy[0..seed.footer.len];
    @memcpy(footer, seed.footer);
    for (0..smith.valueRangeAtMost(u8, 0, 4)) |_| {
        footer[smith.valueRangeLessThan(u32, 0, @intCast(footer.len))] = smith.value(u8);
    }
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    _ = zparq.metadata.parse(arena.allocator(), footer, .{}) catch {};
}

test "[fuzz] - [footer]: damaged footers parse to metadata or a named error without a crash" {
    try std.testing.fuzz(FooterSeed{ .footer = footerOf(nested) }, damageFooter, .{
        .corpus = &.{ "", "\x00\x01\x02\x03", "\xff\xfe\x00\x00\x10\x20\x30\x40" },
    });
}
