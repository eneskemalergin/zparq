//! PLAIN byte arrays: the decoder of length-prefixed values, and the short-copy
//! kernel the byte-array paths share. Fixed-width PLAIN values are copied by the
//! decoder's own kernels. Input shorter than the
//! values it declares returns `error.CorruptPage`.

const std = @import("std");

pub const Error = error{ CorruptPage, OutOfMemory };

/// Copies `src` into `dst`, which has the same length. Runs of up to 128
/// bytes move in overlapping 16-byte or 8-byte words, so a value costs a few
/// loads and stores; longer runs use `@memcpy`.
pub fn copyBytes(dst: []u8, src: []const u8) void {
    std.debug.assert(dst.len == src.len);
    const n = src.len;
    if (n >= 128) return @memcpy(dst, src);
    if (n >= 16) {
        var i: usize = 0;
        while (i + 16 < n) : (i += 16) dst[i..][0..16].* = src[i..][0..16].*;
        dst[n - 16 ..][0..16].* = src[n - 16 ..][0..16].*;
    } else if (n >= 8) {
        dst[0..8].* = src[0..8].*;
        dst[n - 8 ..][0..8].* = src[n - 8 ..][0..8].*;
    } else if (n >= 4) {
        const head = std.mem.readInt(u32, src[0..4], .little);
        const tail = std.mem.readInt(u32, src[n - 4 ..][0..4], .little);
        std.mem.writeInt(u32, dst[0..4], head, .little);
        std.mem.writeInt(u32, dst[n - 4 ..][0..4], tail, .little);
    } else if (n > 0) {
        dst[0] = src[0];
        dst[n / 2] = src[n / 2];
        dst[n - 1] = src[n - 1];
    }
}

/// Values that a call of `decodeByteArrays` decoded, and the bytes they took.
pub const Decoded = struct { values: usize, bytes: usize };

/// Decodes `ends.len` length-prefixed byte arrays. Appends their bytes to
/// `bytes` and writes each value's end offset, measured from the start of
/// `bytes`, to `ends`. With `cut`, `src` goes on elsewhere, and only the values
/// that lie whole in it are decoded.
pub fn decodeByteArrays(
    allocator: std.mem.Allocator,
    src: []const u8,
    ends: []u32,
    bytes: *std.ArrayList(u8),
    cut: bool,
) Error!Decoded {
    // One pass over the length prefixes checks every length against the page
    // and sizes the reservation to the bytes these values hold, so a step
    // does not reserve the rest of the page. The copy pass relies on it.
    var total: usize = 0;
    var scan: usize = 0;
    const whole = for (ends, 0..) |_, i| {
        if (src.len - scan < 4) break i;
        const len = std.mem.readInt(u32, src[scan..][0..4], .little);
        if (len > src.len - scan - 4) break i;
        total += len;
        scan += 4 + @as(usize, len);
    } else ends.len;
    if (whole < ends.len and !cut) return error.CorruptPage;
    const start = bytes.items.len;
    if (total > std.math.maxInt(u32) - start) return error.CorruptPage;
    try bytes.ensureUnusedCapacity(allocator, total);
    const region = bytes.addManyAsSliceAssumeCapacity(total);
    var pos: usize = 0;
    var written: usize = 0;
    for (ends[0..whole]) |*end| {
        const len = std.mem.readInt(u32, src[pos..][0..4], .little);
        pos += 4;
        copyBytes(region[written..][0..len], src[pos..][0..len]);
        pos += len;
        written += len;
        end.* = @intCast(start + written);
    }
    return .{ .values = whole, .bytes = pos };
}

test "[unit] - [plain]: decodes byte arrays into one buffer with end offsets" {
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(std.testing.allocator);
    var ends: [3]u32 = undefined;
    const src = [_]u8{ 2, 0, 0, 0, 'h', 'i', 0, 0, 0, 0, 3, 0, 0, 0, 'a', 'b', 'c' };
    try std.testing.expectEqual(Decoded{ .values = 3, .bytes = src.len }, try decodeByteArrays(std.testing.allocator, &src, &ends, &bytes, false));
    try std.testing.expectEqualSlices(u32, &.{ 2, 2, 5 }, &ends);
    try std.testing.expectEqualStrings("hiabc", bytes.items);
    // A source that is cut anywhere in the third value gives the two before it.
    for (10..src.len) |length| {
        bytes.clearRetainingCapacity();
        try std.testing.expectEqual(Decoded{ .values = 2, .bytes = 10 }, try decodeByteArrays(std.testing.allocator, src[0..length], &ends, &bytes, true));
        try std.testing.expectEqualStrings("hi", bytes.items);
    }
}

test "[unit] - [plain]: copies byte runs of every short length exactly" {
    var source: [300]u8 = undefined;
    for (&source, 0..) |*byte, i| byte.* = @truncate(i * 37 + 11);
    var target: [300]u8 = undefined;
    for (0..source.len + 1) |len| {
        @memset(&target, 0xee);
        copyBytes(target[0..len], source[0..len]);
        try std.testing.expectEqualSlices(u8, source[0..len], target[0..len]);
        try std.testing.expectEqual(@as(u8, 0xee), if (len < target.len) target[len] else 0xee);
    }
}

test "[failure] - [plain]: rejects byte-array lengths past the page" {
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(std.testing.allocator);
    var ends: [1]u32 = undefined;
    try std.testing.expectError(error.CorruptPage, decodeByteArrays(std.testing.allocator, &.{ 5, 0, 0, 0, 'a' }, &ends, &bytes, false));
    try std.testing.expectError(error.CorruptPage, decodeByteArrays(std.testing.allocator, &.{ 5, 0, 0 }, &ends, &bytes, false));
}
