//! CRC-32 (IEEE 802.3, reflected) for page checksums. The loop consumes sixteen
//! bytes per step with sixteen table lookups that do not depend on each other,
//! where the byte-at-a-time form makes every lookup wait for the one before.

const std = @import("std");

const polynomial: u32 = 0xedb88320;

/// `tables[k][b]` is the CRC of byte `b` followed by `k` zero bytes.
const tables: [16][256]u32 = build: {
    @setEvalBranchQuota(40_000);
    var result: [16][256]u32 = undefined;
    for (0..256) |byte| {
        var crc: u32 = @intCast(byte);
        for (0..8) |_| crc = if (crc & 1 != 0) (crc >> 1) ^ polynomial else crc >> 1;
        result[0][byte] = crc;
    }
    for (1..16) |k| for (0..256) |byte| {
        const previous = result[k - 1][byte];
        result[k][byte] = (previous >> 8) ^ result[0][previous & 0xff];
    };
    break :build result;
};

/// The state of an empty checksum. `update` folds bytes into a state, and
/// `finish` turns the state into the checksum.
pub const initial: u32 = 0xffff_ffff;

/// The checksum of `bytes`: the same value as `std.hash.Crc32.hash`.
pub fn hash(bytes: []const u8) u32 {
    return finish(update(initial, bytes));
}

pub fn finish(state: u32) u32 {
    return ~state;
}

/// Folds `bytes` into `state`. Folding a value in pieces gives the checksum of
/// its whole.
pub fn update(state: u32, bytes: []const u8) u32 {
    var crc = state;
    var rest = bytes;
    while (rest.len >= 16) {
        const word0 = std.mem.readInt(u32, rest[0..4], .little) ^ crc;
        const word1 = std.mem.readInt(u32, rest[4..8], .little);
        const word2 = std.mem.readInt(u32, rest[8..12], .little);
        const word3 = std.mem.readInt(u32, rest[12..16], .little);
        crc = tables[15][word0 & 0xff] ^ tables[14][(word0 >> 8) & 0xff] ^
            tables[13][(word0 >> 16) & 0xff] ^ tables[12][word0 >> 24] ^
            tables[11][word1 & 0xff] ^ tables[10][(word1 >> 8) & 0xff] ^
            tables[9][(word1 >> 16) & 0xff] ^ tables[8][word1 >> 24] ^
            tables[7][word2 & 0xff] ^ tables[6][(word2 >> 8) & 0xff] ^
            tables[5][(word2 >> 16) & 0xff] ^ tables[4][word2 >> 24] ^
            tables[3][word3 & 0xff] ^ tables[2][(word3 >> 8) & 0xff] ^
            tables[1][(word3 >> 16) & 0xff] ^ tables[0][word3 >> 24];
        rest = rest[16..];
    }
    for (rest) |byte| crc = (crc >> 8) ^ tables[0][(crc ^ byte) & 0xff];
    return crc;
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
        try std.testing.expectEqual(hash(&bytes), finish(state));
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
