//! Decodes the PLAIN encoding into dense values.
//!
//! Each function decodes exactly the requested number of values from the
//! start of `src` and returns the number of bytes consumed. Input shorter
//! than those values returns `error.CorruptPage`.

const std = @import("std");
const builtin = @import("builtin");

const bits = @import("../bits.zig");

pub const Error = error{ CorruptPage, OutOfMemory };

/// Decodes `out.len` little-endian fixed-width values: `i32`, `i64`, `f32`,
/// `f64`, or `[12]u8` for INT96.
pub fn decodeFixed(comptime T: type, src: []const u8, out: []T) Error!usize {
    const len = std.math.mul(usize, out.len, @sizeOf(T)) catch return error.CorruptPage;
    if (len > src.len) return error.CorruptPage;
    if (builtin.cpu.arch.endian() == .little or T == [12]u8) {
        @memcpy(std.mem.sliceAsBytes(out), src[0..len]);
    } else {
        const Bits = @Int(.unsigned, @bitSizeOf(T));
        for (out, 0..) |*slot, i| {
            slot.* = @bitCast(std.mem.readInt(Bits, src[i * @sizeOf(T) ..][0..@sizeOf(T)], .little));
        }
    }
    return len;
}

/// Copies `count` bit-packed booleans (LSB first) into `out` starting at bit
/// `out_bit`. Returns the bytes consumed.
pub fn decodeBooleans(src: []const u8, count: usize, out: []u8, out_bit: usize) Error!usize {
    const len = count / 8 + @intFromBool(count % 8 != 0);
    if (len > src.len) return error.CorruptPage;
    bits.copy(out, out_bit, src, 0, count);
    return len;
}

/// Decodes `count` length-prefixed byte arrays. Appends their bytes to
/// `bytes` and writes each value's end offset, measured from the start of
/// `bytes`, to `ends`. Returns the bytes consumed.
pub fn decodeByteArrays(
    allocator: std.mem.Allocator,
    src: []const u8,
    ends: []u32,
    bytes: *std.ArrayList(u8),
) Error!usize {
    // The values cannot hold more bytes than the page, so one reservation
    // covers every append below.
    try bytes.ensureUnusedCapacity(allocator, src.len);
    var pos: usize = 0;
    for (ends) |*end| {
        if (src.len - pos < 4) return error.CorruptPage;
        const len = std.mem.readInt(u32, src[pos..][0..4], .little);
        pos += 4;
        if (len > src.len - pos) return error.CorruptPage;
        bytes.appendSliceAssumeCapacity(src[pos..][0..len]);
        pos += len;
        end.* = std.math.cast(u32, bytes.items.len) orelse return error.CorruptPage;
    }
    return pos;
}

/// Copies `count` values of `width` bytes each. Returns the bytes consumed.
pub fn decodeFixedLenByteArrays(src: []const u8, width: usize, out: []u8) Error!usize {
    if (out.len > src.len) return error.CorruptPage;
    std.debug.assert(width == 0 or out.len % width == 0);
    @memcpy(out, src[0..out.len]);
    return out.len;
}

test "[unit] - [plain]: decodes fixed-width values and reports bytes used" {
    var ints: [2]i32 = undefined;
    try std.testing.expectEqual(@as(usize, 8), try decodeFixed(i32, &.{ 1, 0, 0, 0, 0xfe, 0xff, 0xff, 0xff, 9 }, &ints));
    try std.testing.expectEqualSlices(i32, &.{ 1, -2 }, &ints);
    var doubles: [1]f64 = undefined;
    _ = try decodeFixed(f64, &.{ 0, 0, 0, 0, 0, 0, 0xf0, 0x3f }, &doubles);
    try std.testing.expectEqual(@as(f64, 1.0), doubles[0]);
}

test "[unit] - [plain]: decodes byte arrays into one buffer with end offsets" {
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(std.testing.allocator);
    var ends: [3]u32 = undefined;
    const src = [_]u8{ 2, 0, 0, 0, 'h', 'i', 0, 0, 0, 0, 3, 0, 0, 0, 'a', 'b', 'c' };
    try std.testing.expectEqual(src.len, try decodeByteArrays(std.testing.allocator, &src, &ends, &bytes));
    try std.testing.expectEqualSlices(u32, &.{ 2, 2, 5 }, &ends);
    try std.testing.expectEqualStrings("hiabc", bytes.items);
}

test "[failure] - [plain]: rejects lengths past the page and short fixed input" {
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(std.testing.allocator);
    var ends: [1]u32 = undefined;
    try std.testing.expectError(error.CorruptPage, decodeByteArrays(std.testing.allocator, &.{ 5, 0, 0, 0, 'a' }, &ends, &bytes));
    try std.testing.expectError(error.CorruptPage, decodeByteArrays(std.testing.allocator, &.{ 5, 0, 0 }, &ends, &bytes));
    var longs: [1]i64 = undefined;
    try std.testing.expectError(error.CorruptPage, decodeFixed(i64, &.{ 1, 2, 3, 4, 5, 6, 7 }, &longs));
    var flba: [8]u8 = undefined;
    try std.testing.expectError(error.CorruptPage, decodeFixedLenByteArrays(&.{ 1, 2, 3 }, 4, &flba));
}

test "[unit] - [plain]: copies booleans to an unaligned bit offset" {
    var out = [_]u8{ 0, 0 };
    // 0b0000_0101: true, false, true.
    try std.testing.expectEqual(@as(usize, 1), try decodeBooleans(&.{0x05}, 3, &out, 6));
    try std.testing.expectEqualSlices(u8, &.{ 0x40, 0x01 }, &out);
}
