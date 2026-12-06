//! Fixtures and comparison helpers shared by the public suites. The fixtures
//! are small files written by PyArrow or DuckDB with the recipes in
//! `tools/fixtures.py`, embedded once.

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

// Zig 0.17's `zig fmt` rewrites `@intFromEnum` and `@enumFromInt` to
// `@backingInt` and `@fromBackingInt`, which Zig 0.16 cannot compile. These
// shims keep the conversions out of the formatter's reach. They copy
// `src/compat.zig`, which the tests cannot import.
// zig fmt: off

/// The integer value of an enum: `@intFromEnum` on both versions. Zig 0.17's
/// formatter rewrites that builtin to `@backingInt`, which Zig 0.16 lacks.
pub fn enumToInt(e: anytype) @typeInfo(@TypeOf(e)).@"enum".tag_type {
    return @intFromEnum(e);
}

/// The value of enum `E` for the integer `raw`: `@enumFromInt` on both versions.
/// Zig 0.17's formatter rewrites that builtin to `@fromBackingInt`, which Zig
/// 0.16 lacks.
pub fn enumFromInt(comptime E: type, raw: anytype) E {
    return @enumFromInt(raw);
}

// zig fmt: on

/// The fixture names in declaration order. Zig 0.17 lists a container's
/// declarations as `decl_names`; Zig 0.16 lists `decls` with a name each.
pub fn fixtureNames() []const [:0]const u8 {
    const info = @typeInfo(fixtures).@"struct";
    if (comptime @hasField(@TypeOf(info), "decl_names")) return info.decl_names;
    comptime var names: [info.decls.len][:0]const u8 = undefined;
    inline for (info.decls, 0..) |d, i| names[i] = d.name;
    const out = names;
    return &out;
}

/// The member names of the error set `Set`, or null for `anyerror`. Zig 0.17
/// lists them as `error_names`; Zig 0.16 lists the errors with a name each.
pub fn errorNames(comptime Set: type) ?[]const [:0]const u8 {
    const info = @typeInfo(Set).error_set;
    if (comptime @typeInfo(@TypeOf(info)) != .optional) return info.error_names;
    const errors = info orelse return null;
    comptime var names: [errors.len][:0]const u8 = undefined;
    inline for (errors, 0..) |e, i| names[i] = e.name;
    const out = names;
    return &out;
}

/// `std.testing.expectEqualSlices` for fixed-width values, which
/// `ColumnChunk.values` returns as they lie in their page, so unaligned.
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

/// The bytes of `s` repeated `n` times, as a comptime-known slice. Zig 0.17
/// removed the `**` operator on arrays and slices.
pub fn repeat(comptime s: []const u8, comptime n: usize) []const u8 {
    comptime {
        @setEvalBranchQuota(n * s.len * 16 + 1000);
        var out: []const u8 = "";
        for (0..n) |_| out = out ++ s;
        return out;
    }
}

/// Checks that `actual` holds the rows of `expected` for a flat column: the
/// length, each row's null flag, and each present value through the accessor
/// of its physical type. Byte layouts are checked by the suites that own them.
pub fn expectSameBatch(expected: *const zparq.ColumnChunk, actual: *const zparq.ColumnChunk) !void {
    try std.testing.expectEqual(expected.physical_type, actual.physical_type);
    try std.testing.expectEqual(expected.len, actual.len);
    try std.testing.expectEqual(expected.null_entries, actual.null_entries);
    for (0..expected.len) |i| {
        const null_row = expected.isNull(i);
        try std.testing.expectEqual(null_row, actual.isNull(i));
        if (null_row) continue;
        switch (expected.physical_type) {
            .boolean => try std.testing.expectEqual(expected.boolean(i), actual.boolean(i)),
            .int32 => try std.testing.expectEqual((try expected.values(i32))[i], (try actual.values(i32))[i]),
            .int64 => try std.testing.expectEqual((try expected.values(i64))[i], (try actual.values(i64))[i]),
            .float => try std.testing.expectEqual(@as(u32, @bitCast((try expected.values(f32))[i])), @as(u32, @bitCast((try actual.values(f32))[i]))),
            .double => try std.testing.expectEqual(@as(u64, @bitCast((try expected.values(f64))[i])), @as(u64, @bitCast((try actual.values(f64))[i]))),
            .byte_array, .fixed_len_byte_array => try std.testing.expectEqualSlices(u8, expected.byteArray(i), actual.byteArray(i)),
            else => return error.TestUnexpectedResult,
        }
    }
}

/// Whether row `i` of `array` is valid. An array without a validity buffer has
/// every row valid.
pub fn validAt(array: *const zparq.arrow.Array, i: usize) bool {
    const validity: ?[*]const u8 = if (array.buffers.?[0]) |ptr| @ptrCast(ptr) else null;
    const bitmap = validity orelse return true;
    return (bitmap[i / 8] >> @intCast(i % 8)) & 1 == 1;
}

/// Bytes of one fixed-width value for an Arrow format string.
pub fn fixedWidth(format: []const u8) usize {
    if (std.mem.startsWith(u8, format, "w:")) return std.fmt.parseInt(usize, format[2..], 10) catch unreachable;
    if (std.mem.startsWith(u8, format, "d:")) return 16;
    if (std.mem.startsWith(u8, format, "ts")) return 8;
    // Time32 counts seconds or milliseconds; Time64 counts microseconds or nanoseconds.
    if (std.mem.startsWith(u8, format, "tt")) return if (format[2] == 's' or format[2] == 'm') 4 else 8;
    // Date32 counts days; Date64 counts milliseconds.
    if (std.mem.startsWith(u8, format, "td")) return if (format[2] == 'D') 4 else 8;
    return switch (format[0]) {
        'c', 'C' => 1,
        's', 'S', 'e' => 2,
        'i', 'I', 'f' => 4,
        'l', 'L', 'g' => 8,
        else => unreachable,
    };
}

/// The entry `index` of an offsets buffer: 64-bit entries when `wide`, else 32-bit.
pub fn offsetAt(offsets: [*]const u8, index: usize, wide: bool) usize {
    const value: i64 = if (wide) std.mem.readInt(i64, offsets[index * 8 ..][0..8], .little) else std.mem.readInt(i32, offsets[index * 4 ..][0..4], .little);
    return @intCast(value);
}
