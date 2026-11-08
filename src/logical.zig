//! Conversions from Parquet physical values to the values their logical
//! annotations describe.
//!
//! The reader returns physical values; these functions interpret one value
//! at a time and reject values outside the destination's range instead of
//! clamping them.

const std = @import("std");

/// Julian day number of 1970-01-01.
pub const UNIX_EPOCH_JULIAN_DAY = 2_440_588;
pub const NANOS_PER_DAY: i64 = 86_400 * std.time.ns_per_s;

/// Converts an INT96 timestamp (nanoseconds of the day as a little-endian
/// i64, then the Julian day as a little-endian i32, as Spark and Impala
/// write it) to nanoseconds since the Unix epoch.
pub fn int96ToUnixNanos(value: [12]u8) error{TimestampOutOfRange}!i64 {
    const nanos_of_day = std.mem.readInt(i64, value[0..8], .little);
    const julian_day = std.mem.readInt(i32, value[8..12], .little);
    if (nanos_of_day < 0 or nanos_of_day >= NANOS_PER_DAY) return error.TimestampOutOfRange;
    const days = @as(i64, julian_day) - UNIX_EPOCH_JULIAN_DAY;
    const nanos = @as(i128, days) * NANOS_PER_DAY + nanos_of_day;
    return std.math.cast(i64, nanos) orelse error.TimestampOutOfRange;
}

/// Converts a FLOAT16 value (a 2-byte FIXED_LEN_BYTE_ARRAY holding an IEEE
/// half-precision number, little-endian) to f32. The conversion is exact.
pub fn float16ToF32(value: [2]u8) f32 {
    const half: f16 = @bitCast(std.mem.readInt(u16, &value, .little));
    return @floatCast(half);
}

/// Converts the big-endian two's complement value in the first `width` bytes of
/// `window`, with 1 <= width <= 8, to i128. One load replaces the byte loop:
/// the arithmetic shift drops the bytes past `width` and sign-fills the rest.
pub fn decimalWindow(window: *const [8]u8, width: usize) i128 {
    std.debug.assert(width >= 1 and width <= 8);
    const raw: i64 = @bitCast(std.mem.readInt(u64, window, .big));
    const shift: u6 = @intCast(64 - 8 * width);
    return raw >> shift;
}

/// Converts the unscaled value of a DECIMAL stored as BYTE_ARRAY or
/// FIXED_LEN_BYTE_ARRAY (big-endian two's complement) to i128. Values wider
/// than 16 bytes must still fit in i128.
pub fn decimalToI128(bytes: []const u8) error{DecimalOutOfRange}!i128 {
    if (bytes.len == 0) return 0;
    const negative = bytes[0] & 0x80 != 0;
    const extend: u8 = if (negative) 0xff else 0;
    var start: usize = 0;
    if (bytes.len > 16) {
        // The extra leading bytes must be sign extension.
        start = bytes.len - 16;
        for (bytes[0..start]) |byte| if (byte != extend) return error.DecimalOutOfRange;
        if ((bytes[start] & 0x80 != 0) != negative) return error.DecimalOutOfRange;
    }
    // Shifting the bytes in over all ones (negative) or all zeros gives the
    // sign extension without a variable-length copy.
    var value: u128 = if (negative) std.math.maxInt(u128) else 0;
    for (bytes[start..]) |byte| value = (value << 8) | byte;
    return @bitCast(value);
}

test "[unit] - [int96]: converts Spark timestamps and rejects out-of-range days" {
    // 2000-01-01T00:00:01: Julian day 2451545, one second into the day.
    var value: [12]u8 = undefined;
    std.mem.writeInt(i64, value[0..8], std.time.ns_per_s, .little);
    std.mem.writeInt(i32, value[8..12], 2_451_545, .little);
    try std.testing.expectEqual(@as(i64, 946_684_801_000_000_000), try int96ToUnixNanos(value));

    std.mem.writeInt(i32, value[8..12], std.math.maxInt(i32), .little);
    try std.testing.expectError(error.TimestampOutOfRange, int96ToUnixNanos(value));
    std.mem.writeInt(i32, value[8..12], UNIX_EPOCH_JULIAN_DAY, .little);
    std.mem.writeInt(i64, value[0..8], NANOS_PER_DAY, .little);
    try std.testing.expectError(error.TimestampOutOfRange, int96ToUnixNanos(value));
}

test "[unit] - [float16]: converts half-precision values exactly" {
    try std.testing.expectEqual(@as(f32, 1.0), float16ToF32(.{ 0x00, 0x3c }));
    try std.testing.expectEqual(@as(f32, -2.0), float16ToF32(.{ 0x00, 0xc0 }));
    try std.testing.expectEqual(@as(f32, 65504.0), float16ToF32(.{ 0xff, 0x7b }));
    try std.testing.expect(std.math.isNan(float16ToF32(.{ 0x01, 0x7e })));
}

test "[edge] - [int96]: checks the final timestamp at both i64 limits" {
    const timestamps = [_]i128{
        @as(i128, std.math.minInt(i64)) - 1,
        std.math.minInt(i64),
        @as(i128, std.math.minInt(i64)) + 1,
        -1,
        0,
        std.math.maxInt(i64),
        @as(i128, std.math.maxInt(i64)) + 1,
    };
    for (timestamps) |nanos| {
        var value: [12]u8 = undefined;
        const day = @divFloor(nanos, NANOS_PER_DAY) + UNIX_EPOCH_JULIAN_DAY;
        std.mem.writeInt(i64, value[0..8], @intCast(@mod(nanos, NANOS_PER_DAY)), .little);
        std.mem.writeInt(i32, value[8..12], @intCast(day), .little);
        if (std.math.cast(i64, nanos)) |expected| {
            try std.testing.expectEqual(expected, try int96ToUnixNanos(value));
        } else {
            try std.testing.expectError(error.TimestampOutOfRange, int96ToUnixNanos(value));
        }
    }
}

test "[unit] - [decimal]: sign-extends big-endian unscaled values" {
    try std.testing.expectEqual(@as(i128, 0x0102), try decimalToI128(&.{ 0x01, 0x02 }));
    try std.testing.expectEqual(@as(i128, -2), try decimalToI128(&.{ 0xff, 0xfe }));
    try std.testing.expectEqual(@as(i128, -1), try decimalToI128(&@as([20]u8, @splat(0xff))));
    try std.testing.expectError(error.DecimalOutOfRange, decimalToI128(&([_]u8{0x01} ++ @as([16]u8, @splat(0)))));
}

test "[unit] - [decimal]: a fixed-width window converts like the byte loop" {
    const values = [_][]const u8{
        &.{0x01},
        &.{0xff},
        &.{ 0x80, 0x00 },
        &.{ 0x7f, 0xff, 0xff },
        &.{ 0xff, 0x00, 0x01 },
        &.{ 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd },
        &.{ 0x80, 0, 0, 0, 0, 0, 0, 0 },
    };
    for (values) |value| {
        // The bytes past the value hold garbage: the conversion must shift them out.
        var window: [8]u8 = @splat(0xee);
        @memcpy(window[0..value.len], value);
        try std.testing.expectEqual(try decimalToI128(value), decimalWindow(&window, value.len));
    }
}
