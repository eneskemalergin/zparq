//! The leading bytes of a value as one integer, which stands for a short value whole:
//! two values of at most `width` bytes are equal when their lengths and keys are.

const std = @import("std");

const bits = @import("bits.zig");

/// Bytes that a key holds.
pub const width = 16;

/// The first `width` bytes of `value` as a big-endian integer, with zeros after a
/// shorter value. Keys that differ order as the values do, byte by byte.
pub fn of(value: []const u8) u128 {
    return switch (value.len) {
        0 => 0,
        1...3 => blk: {
            var short: u32 = 0;
            for (value) |byte| short = short << 8 | byte;
            break :blk @as(u128, short) << @intCast(8 * (width - value.len));
        },
        // Two loads that overlap where the value is shorter than both together.
        4...7 => @as(u128, std.mem.readInt(u32, value[0..4], .big)) << 96 |
            @as(u128, std.mem.readInt(u32, value[value.len - 4 ..][0..4], .big)) << @intCast(8 * (width - value.len)),
        8...15 => @as(u128, std.mem.readInt(u64, value[0..8], .big)) << 64 |
            @as(u128, std.mem.readInt(u64, value[value.len - 8 ..][0..8], .big)) << @intCast(8 * (width - value.len)),
        else => std.mem.bigToNative(u128, bits.loadAs(u128, value[0..width])),
    };
}

test "[edge] - [short key]: a key holds the leading bytes of a value of any length" {
    var value: [20]u8 = undefined;
    for (&value, 0..) |*byte, i| byte.* = @intCast(0xf0 - 11 * i);
    for (0..value.len + 1) |len| {
        var expected: [width]u8 = @splat(0);
        const held = @min(len, width);
        @memcpy(expected[0..held], value[0..held]);
        try std.testing.expectEqual(std.mem.readInt(u128, &expected, .big), of(value[0..len]));
    }
}
