//! Fixtures and comparison helpers shared by the public suites. The fixtures
//! are small files written by PyArrow or DuckDB with the recipes in
//! `tools/fixtures.py`, embedded once.

const std = @import("std");
const zarrow = @import("zarrow");

pub const fixtures = struct {
    pub const byte_stream_split = @embedFile("data/byte_stream_split.parquet");
    pub const delta_byte_array = @embedFile("data/delta_byte_array.parquet");
    pub const delta_fixed = @embedFile("data/delta_fixed.parquet");
    pub const delta_length_byte_array = @embedFile("data/delta_length_byte_array.parquet");
    pub const dictionary_fallback = @embedFile("data/dictionary_fallback.parquet");
    pub const pruning = @embedFile("data/pruning.parquet");
    pub const dictionary_v2 = @embedFile("data/dictionary_v2.parquet");
    pub const duckdb_flat_plain = @embedFile("data/duckdb_flat_plain.parquet");
    pub const duckdb_nullable = @embedFile("data/duckdb_nullable.parquet");
    pub const flat_plain = @embedFile("data/flat_plain.parquet");
    pub const gzip_v1 = @embedFile("data/gzip_v1.parquet");
    pub const gzip_v2 = @embedFile("data/gzip_v2.parquet");
    pub const int96 = @embedFile("data/int96.parquet");
    pub const logical_types = @embedFile("data/logical_types.parquet");
    pub const nested = @embedFile("data/nested.parquet");
    pub const nested_strings = @embedFile("data/nested_strings.parquet");
    pub const struct_list = @embedFile("data/struct_list.parquet");
    pub const plain_crc = @embedFile("data/plain_crc.parquet");
    pub const snappy_v1 = @embedFile("data/snappy_v1.parquet");
    pub const snappy_v2 = @embedFile("data/snappy_v2.parquet");
    pub const zstd_v1 = @embedFile("data/zstd_v1.parquet");
    pub const zstd_v2 = @embedFile("data/zstd_v2.parquet");
};

/// Checks that `actual` holds the rows of `expected` for a flat column: the
/// length, each row's null flag, and each present value through the accessor
/// of its physical type. Byte layouts are checked by the suites that own them.
pub fn expectSameBatch(expected: *const zarrow.Batch, actual: *const zarrow.Batch) !void {
    try std.testing.expectEqual(expected.physical_type, actual.physical_type);
    try std.testing.expectEqual(expected.len, actual.len);
    try std.testing.expectEqual(expected.null_count, actual.null_count);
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
