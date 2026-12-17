//! Fixtures and helpers that the suites share. The fixtures are small files that PyArrow or DuckDB
//! wrote by the recipes in `tools/fixtures.py`.
//!
//! Zig 0.16 and 0.17 name some things in two ways: the members of a type's info, the conversions of
//! enums, and the repetition of a text. The helpers for these compile with both, and the formatter
//! leaves the conversions alone, since that of 0.17 would rename them to builtins that 0.16 has
//! not.

const std = @import("std");
const zparq = @import("zparq");

pub const fixtures = struct {
    pub const brotli_v1 = @embedFile("data/brotli_v1.parquet");
    pub const byte_stream_split = @embedFile("data/byte_stream_split.parquet");
    pub const case_dictionary = @embedFile("data/case_dictionary.parquet");
    pub const case_types = @embedFile("data/case_types.parquet");
    pub const delta_byte_array = @embedFile("data/delta_byte_array.parquet");
    pub const delta_fixed = @embedFile("data/delta_fixed.parquet");
    pub const delta_length_byte_array = @embedFile("data/delta_length_byte_array.parquet");
    pub const dictionary_fallback = @embedFile("data/dictionary_fallback.parquet");
    pub const pruning = @embedFile("data/pruning.parquet");
    pub const float_order = @embedFile("data/float_order.parquet");
    pub const dictionary_v2 = @embedFile("data/dictionary_v2.parquet");
    pub const empty_row_group = @embedFile("data/empty_row_group.parquet");
    pub const duckdb_flat_plain = @embedFile("data/duckdb_flat_plain.parquet");
    pub const duckdb_nullable = @embedFile("data/duckdb_nullable.parquet");
    pub const fastparquet = @embedFile("data/fastparquet.parquet");
    pub const flat_plain = @embedFile("data/flat_plain.parquet");
    pub const gzip_v1 = @embedFile("data/gzip_v1.parquet");
    pub const gzip_v2 = @embedFile("data/gzip_v2.parquet");
    pub const int96 = @embedFile("data/int96.parquet");
    pub const logical_types = @embedFile("data/logical_types.parquet");
    pub const timestamp_units = @embedFile("data/timestamp_units.parquet");
    pub const nested = @embedFile("data/nested.parquet");
    pub const nested_strings = @embedFile("data/nested_strings.parquet");
    pub const null_parents = @embedFile("data/null_parents.parquet");
    pub const struct_list = @embedFile("data/struct_list.parquet");
    pub const plain_crc = @embedFile("data/plain_crc.parquet");
    pub const snappy_v1 = @embedFile("data/snappy_v1.parquet");
    pub const snappy_v2 = @embedFile("data/snappy_v2.parquet");
    pub const zstd_v1 = @embedFile("data/zstd_v1.parquet");
    pub const zstd_v2 = @embedFile("data/zstd_v2.parquet");
};

// zig fmt: off

pub fn enumToInt(e: anytype) @typeInfo(@TypeOf(e)).@"enum".tag_type {
    return @intFromEnum(e);
}

pub fn enumFromInt(comptime E: type, raw: anytype) E {
    return @enumFromInt(raw);
}

// zig fmt: on

pub fn fixtureNames() []const [:0]const u8 {
    const info = @typeInfo(fixtures).@"struct";
    if (comptime @hasField(@TypeOf(info), "decl_names")) return info.decl_names;
    comptime var names: [info.decls.len][:0]const u8 = undefined;
    inline for (info.decls, 0..) |d, i| names[i] = d.name;
    const out = names;
    return &out;
}

pub fn errorNames(comptime Set: type) ?[]const [:0]const u8 {
    const info = @typeInfo(Set).error_set;
    if (comptime @typeInfo(@TypeOf(info)) != .optional) return info.error_names;
    const errors = info orelse return null;
    comptime var names: [errors.len][:0]const u8 = undefined;
    inline for (errors, 0..) |e, i| names[i] = e.name;
    const out = names;
    return &out;
}

pub fn expectValues(comptime T: type, expected: []align(1) const T, actual: []align(1) const T) !void {
    if (expected.len != actual.len) {
        std.debug.print("expected {d} values, found {d}\n", .{ expected.len, actual.len });
        return error.TestExpectedEqual;
    }
    for (expected, actual, 0..) |want, got, index| {
        if (!std.meta.eql(want, got)) {
            std.debug.print("value {d}: expected {any}, found {any}\n", .{ index, want, got });
            return error.TestExpectedEqual;
        }
    }
}

pub fn repeat(comptime s: []const u8, comptime n: usize) []const u8 {
    comptime {
        @setEvalBranchQuota(n * s.len * 16 + 1000);
        var out: []const u8 = "";
        for (0..n) |_| out = out ++ s;
        return out;
    }
}

pub fn expectSameBatch(expected: *const zparq.ColumnChunk, actual: *const zparq.ColumnChunk) !void {
    try std.testing.expectEqual(expected.nullCount(), actual.nullCount());
    try std.testing.expectEqual(@as(?usize, null), try firstDifference(expected, actual));
}

pub fn firstDifference(expected: *const zparq.ColumnChunk, actual: *const zparq.ColumnChunk) !?usize {
    if (expected.physical_type != actual.physical_type) return 0;
    const shorter = @min(expected.len, actual.len);
    for (0..shorter) |row| {
        if (expected.isNull(row) != actual.isNull(row)) return row;
        if (expected.isNull(row)) continue;
        const same = switch (expected.physical_type) {
            .boolean => expected.boolean(row) == actual.boolean(row),
            .byte_array, .fixed_len_byte_array => std.mem.eql(u8, expected.byteArray(row), actual.byteArray(row)),
            .int32, .int64, .float, .double => |physical| blk: {
                const width = physical.fixedWidth(0).?;
                break :blk std.mem.eql(u8, expected.valueBytes()[row * width ..][0..width], actual.valueBytes()[row * width ..][0..width]);
            },
            else => return error.TestUnexpectedResult,
        };
        if (!same) return row;
    }
    return if (expected.len == actual.len) null else shorter;
}

pub fn validAt(array: *const zparq.arrow.Array, i: usize) bool {
    const validity: ?[*]const u8 = if (array.buffers.?[0]) |ptr| @ptrCast(ptr) else null;
    const bitmap = validity orelse return true;
    return (bitmap[i / 8] >> @intCast(i % 8)) & 1 == 1;
}

pub fn fixedWidth(format: []const u8) usize {
    if (std.mem.startsWith(u8, format, "w:")) return std.fmt.parseInt(usize, format[2..], 10) catch unreachable;
    if (std.mem.startsWith(u8, format, "d:")) return 16;
    if (std.mem.startsWith(u8, format, "ts")) return 8;
    if (std.mem.startsWith(u8, format, "tt")) return if (format[2] == 's' or format[2] == 'm') 4 else 8;
    if (std.mem.startsWith(u8, format, "td")) return if (format[2] == 'D') 4 else 8;
    return switch (format[0]) {
        'c', 'C' => 1,
        's', 'S', 'e' => 2,
        'i', 'I', 'f' => 4,
        'l', 'L', 'g' => 8,
        else => unreachable,
    };
}

pub fn offsetAt(offsets: [*]const u8, index: usize, wide: bool) usize {
    const value: i64 = if (wide) std.mem.readInt(i64, offsets[index * 8 ..][0..8], .little) else std.mem.readInt(i32, offsets[index * 4 ..][0..4], .little);
    return @intCast(value);
}
