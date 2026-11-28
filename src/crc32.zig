//! CRC-32 (IEEE 802.3, reflected) for page checksums, computed by libdeflate, which
//! picks the fastest instructions of the processor when it runs.

const std = @import("std");
const c = @import("clib.zig");

/// The checksum of no bytes, from which `update` starts.
pub const initial: u32 = 0;

/// The checksum of `bytes`: the same value as `std.hash.Crc32.hash`.
pub fn hash(bytes: []const u8) u32 {
    return update(initial, bytes);
}

/// The checksum of the bytes behind `checksum` followed by `bytes`. Folding a value
/// in pieces gives the checksum of its whole.
pub fn update(checksum: u32, bytes: []const u8) u32 {
    return c.libdeflate_crc32(checksum, bytes.ptr, bytes.len);
}

test "[unit] - [crc32]: the check value of 123456789 is CBF43926" {
    try std.testing.expectEqual(@as(u32, 0xcbf43926), hash("123456789"));
}

test "[edge] - [crc32]: every length up to 40 bytes matches the standard library" {
    var bytes: [40]u8 = undefined;
    for (&bytes, 0..) |*byte, i| byte.* = @truncate(i *% 151 +% 7);
    for (0..bytes.len + 1) |length| {
        try std.testing.expectEqual(std.hash.Crc32.hash(bytes[0..length]), hash(bytes[0..length]));
    }
}

test "[property] - [crc32]: pieces folded in turn give the checksum of the whole" {
    var bytes: [77]u8 = undefined;
    for (&bytes, 0..) |*byte, i| byte.* = @truncate(i *% 89 +% 3);
    for (0..bytes.len + 1) |split| {
        const state = update(update(initial, bytes[0..split]), bytes[split..]);
        try std.testing.expectEqual(hash(&bytes), state);
    }
}

test "[property] - [crc32]: a long input matches the standard library" {
    var bytes: [4099]u8 = undefined;
    var state: u32 = 0x9e3779b9;
    for (&bytes) |*byte| {
        state = state *% 1664525 +% 1013904223;
        byte.* = @truncate(state >> 24);
    }
    try std.testing.expectEqual(std.hash.Crc32.hash(&bytes), hash(&bytes));
    try std.testing.expectEqual(std.hash.Crc32.hash(bytes[3..]), hash(bytes[3..]));
}
