//! LSB-first bitmap operations used for validity bitmaps and boolean values.
//!
//! Bit `i` of a bitmap is bit `i % 8` of byte `i / 8`, the order Parquet
//! bit-packing and Arrow validity bitmaps both use. Callers size the bitmaps so
//! that every bit range fits; debug builds assert it, and release builds do not
//! check it.

const std = @import("std");

pub fn get(bits: []const u8, index: usize) bool {
    return (bits[index >> 3] >> @intCast(index & 7)) & 1 == 1;
}

pub fn set(bits: []u8, index: usize, value: bool) void {
    const mask = @as(u8, 1) << @intCast(index & 7);
    if (value) bits[index >> 3] |= mask else bits[index >> 3] &= ~mask;
}

/// Writes `value` over `bytes` in blocks of up to 64, the last of which may overlap the one
/// before it. A `@memset` of a length known only at run time calls the `memset` that Zig
/// links, which writes one byte at a time.
pub fn fillBytes(bytes: []u8, value: u8) void {
    inline for (.{ 64, 16, 4, 1 }) |lanes| {
        if (bytes.len >= lanes) {
            const wide: [lanes]u8 = @splat(value);
            var i: usize = 0;
            while (i + lanes < bytes.len) : (i += lanes) {
                bytes[i..][0..lanes].* = wide;
                // Without this the compiler turns the loop back into a call of `memset`.
                asm volatile ("");
            }
            bytes[bytes.len - lanes ..][0..lanes].* = wide;
            return;
        }
    }
}

/// Sets `len` bits starting at `start` to `value`.
pub fn fill(bits: []u8, start: usize, len: usize, value: bool) void {
    std.debug.assert(start + len <= bits.len * 8);
    var i = start;
    const end = start + len;
    while (i < end and i & 7 != 0) : (i += 1) set(bits, i, value);
    const whole = (end - i) / 8;
    fillBytes(bits[i / 8 ..][0..whole], if (value) 0xff else 0);
    i += whole * 8;
    while (i < end) : (i += 1) set(bits, i, value);
}

/// Returns up to 64 bits of `bits` starting at bit `start`, as the low bits
/// of the result. Bits past `bits.len * 8` read as 0.
pub fn load64(bits: []const u8, start: usize) u64 {
    const byte = start >> 3;
    const shift: u6 = @intCast(start & 7);
    if (bits.len >= 9 and byte <= bits.len - 9) {
        const low = std.mem.readInt(u64, bits[byte..][0..8], .little);
        if (shift == 0) return low;
        return (low >> shift) | (@as(u64, bits[byte + 8]) << @intCast(@as(u7, 64) - shift));
    }
    var buffer: [16]u8 = @splat(0);
    const n = @min(9, bits.len -| byte);
    @memcpy(buffer[0..n], bits[byte..][0..n]);
    const low = std.mem.readInt(u64, buffer[0..8], .little);
    if (shift == 0) return low;
    const high: u64 = buffer[8];
    return (low >> shift) | (high << @intCast(@as(u7, 64) - shift));
}

/// The vector or number that `bytes` holds, by one load. Zig 0.17 builds the result of a
/// `@bitCast` from bytes to a vector or to 128 bits one byte at a time, and `std.mem.readInt` is
/// such a cast.
pub inline fn loadAs(comptime T: type, bytes: *const [@sizeOf(T)]u8) T {
    return @as(*align(1) const T, @ptrCast(bytes)).*;
}

/// Writes a vector or number to `bytes`, by one store.
pub inline fn storeAs(comptime T: type, bytes: *[@sizeOf(T)]u8, value: T) void {
    @as(*align(1) T, @ptrCast(bytes)).* = value;
}

/// The `width` bytes of `bytes` from `at` on, at most eight, as a little-endian integer.
pub fn loadBytes(bytes: []const u8, at: usize, width: usize) u64 {
    std.debug.assert(width > 0 and width <= 8 and at + width <= bytes.len);
    const unused: u6 = @intCast(64 - 8 * width);
    if (at + 8 <= bytes.len) return std.mem.readInt(u64, bytes[at..][0..8], .little) << unused >> unused;
    // Near the end of `bytes`, the eight bytes that end where the value does.
    if (at + width >= 8) return std.mem.readInt(u64, bytes[at + width - 8 ..][0..8], .little) >> unused;
    var word: u64 = 0;
    for (bytes[at..][0..width], 0..) |byte, i| word |= @as(u64, byte) << @intCast(8 * i);
    return word;
}

/// Copies `len` bits from `src` at bit `src_start` to `dst` at bit
/// `dst_start`. The ranges must not overlap.
pub fn copy(dst: []u8, dst_start: usize, src: []const u8, src_start: usize, len: usize) void {
    std.debug.assert(dst_start + len <= dst.len * 8);
    std.debug.assert(src_start + len <= src.len * 8);
    if (dst_start & 7 == 0 and src_start & 7 == 0) {
        const whole = len / 8;
        @memcpy(dst[dst_start / 8 ..][0..whole], src[src_start / 8 ..][0..whole]);
        const done = whole * 8;
        for (done..len) |k| set(dst, dst_start + k, get(src, src_start + k));
        return;
    }
    var k: usize = 0;
    while (k < len) {
        const take = @min(64, len - k);
        const word = load64(src, src_start + k);
        store(dst, dst_start + k, word, take);
        k += take;
    }
}

/// Moves the `len` bits from bit `from` on to bit `to`, which is not after `from`.
pub fn move(bits: []u8, to: usize, from: usize, len: usize) void {
    std.debug.assert(to <= from and from + len <= bits.len * 8);
    var k: usize = 0;
    // Each word is read before the bits it covers are written.
    while (k < len) : (k += 64) store(bits, to + k, load64(bits, from + k), @min(64, len - k));
}

/// Writes the low `len` bits of `word` (at most 64) at bit `start`. Away from the end
/// of `bits` that takes one step; near it, one step per byte the bits touch.
pub fn store(bits: []u8, start: usize, word: u64, len: usize) void {
    std.debug.assert(len <= 64 and start + len <= bits.len * 8);
    const first = start >> 3;
    if (len > 0 and bits.len >= 9 and first <= bits.len - 9) {
        const ones = @as(u64, std.math.maxInt(u64)) >> @intCast(64 - len);
        const shift: u6 = @intCast(start & 7);
        const low = bits[first..][0..8];
        std.mem.writeInt(u64, low, (std.mem.readInt(u64, low, .little) & ~(ones << shift)) | ((word & ones) << shift), .little);
        if (shift + len <= 64) return;
        const back: u6 = @intCast(@as(u7, 64) - shift);
        const rest: u8 = @truncate(ones >> back);
        bits[first + 8] = (bits[first + 8] & ~rest) | (@as(u8, @truncate(word >> back)) & rest);
        return;
    }
    var k: usize = 0;
    var w = word;
    var pos = start;
    while (k < len) {
        const shift: u3 = @intCast(pos & 7);
        const take = @min(8 - @as(usize, shift), len - k);
        const mask: u8 = @truncate(((@as(u16, 1) << @intCast(take)) - 1) << shift);
        const value = (@as(u8, @truncate(w)) << shift) & mask;
        bits[pos >> 3] = (bits[pos >> 3] & ~mask) | value;
        w >>= @intCast(take);
        k += take;
        pos += take;
    }
}

/// Whether no byte of `bytes` has its high bit set, so the bytes are ASCII.
/// Eight bytes are tested per step; the scan is exact.
pub fn isAscii(bytes: []const u8) bool {
    const block = 64;
    var index: usize = 0;
    while (index + block <= bytes.len) : (index += block) {
        if (@reduce(.Or, @as(@Vector(block, u8), bytes[index..][0..block].*)) >= 0x80) return false;
    }
    var high: u64 = 0;
    while (index + 8 <= bytes.len) : (index += 8) high |= std.mem.readInt(u64, bytes[index..][0..8], .little);
    for (bytes[index..]) |byte| high |= @as(u64, byte);
    return high & 0x8080_8080_8080_8080 == 0;
}

/// Counts set bits in `len` bits starting at `start`.
pub fn count(bits: []const u8, start: usize, len: usize) usize {
    std.debug.assert(start + len <= bits.len * 8);
    var total: usize = 0;
    var k: usize = 0;
    while (k < len) {
        const take = @min(64, len - k);
        var word = load64(bits, start + k);
        if (take < 64) word &= (@as(u64, 1) << @intCast(take)) - 1;
        total += @popCount(word);
        k += take;
    }
    return total;
}

test "[property] - [bitmap]: copy, fill, and count match a bit-by-bit reference" {
    // The oracle reads and writes bits on its own, so a defect in get or set
    // cannot appear in both the reference and the result.
    const Oracle = struct {
        fn get(bytes: []const u8, i: usize) bool {
            return (bytes[i / 8] >> @intCast(i % 8)) & 1 == 1;
        }
        fn set(bytes: []u8, i: usize, value: bool) void {
            const mask = @as(u8, 1) << @intCast(i % 8);
            bytes[i / 8] = if (value) bytes[i / 8] | mask else bytes[i / 8] & ~mask;
        }
    };
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var src: [40]u8 = undefined;
    var dst: [40]u8 = undefined;
    var want: [40]u8 = undefined;
    for (0..2000) |_| {
        random.bytes(&src);
        random.bytes(&dst);
        want = dst;
        const len = random.uintAtMost(usize, 200);
        const src_start = random.uintAtMost(usize, 320 - len);
        const dst_start = random.uintAtMost(usize, 320 - len);
        for (0..len) |k| Oracle.set(&want, dst_start + k, Oracle.get(&src, src_start + k));
        copy(&dst, dst_start, &src, src_start, len);
        try std.testing.expectEqualSlices(u8, &want, &dst);

        var expected: usize = 0;
        for (0..len) |k| expected += @intFromBool(Oracle.get(&src, src_start + k));
        try std.testing.expectEqual(expected, count(&src, src_start, len));

        const value = random.boolean();
        for (0..len) |k| Oracle.set(&want, dst_start + k, value);
        fill(&dst, dst_start, len, value);
        try std.testing.expectEqualSlices(u8, &want, &dst);
    }
}

test "[edge] - [bitmap]: fillBytes writes every byte of a range and none around it" {
    var buffer: [300]u8 = undefined;
    for (0..buffer.len - 2) |len| {
        for (&buffer) |*byte| byte.* = 0xa5;
        fillBytes(buffer[1..][0..len], 0x3c);
        for (buffer, 0..) |byte, i| try std.testing.expectEqual(@as(u8, if (i >= 1 and i <= len) 0x3c else 0xa5), byte);
    }
}

test "[edge] - [short load]: bytes load from every place of a buffer, up to its end" {
    var buffer: [20]u8 = undefined;
    for (&buffer, 1..) |*byte, i| byte.* = @intCast(0x11 * (i % 15) + 3);
    for (1..buffer.len + 1) |size| for (1..@min(size, 8) + 1) |width| for (0..size - width + 1) |at| {
        var expected: u64 = 0;
        for (0..width) |i| expected |= @as(u64, buffer[at + i]) << @intCast(8 * i);
        try std.testing.expectEqual(expected, loadBytes(buffer[0..size], at, width));
    };
}

test "[edge] - [wide load]: vectors and wide numbers move to and from any address" {
    var from: [80]u8 = undefined;
    for (&from, 1..) |*byte, i| byte.* = @intCast(i);
    inline for (.{ @Vector(8, u32), @Vector(16, u16), @Vector(4, u64), u128 }) |T| for (0..17) |at| {
        const size = @sizeOf(T);
        const value = loadAs(T, from[at..][0..size]);
        // The lanes lie in memory in their order.
        if (@typeInfo(T) == .vector) {
            const lanes: [@typeInfo(T).vector.len]@typeInfo(T).vector.child = value;
            try std.testing.expectEqualSlices(u8, from[at..][0..size], std.mem.asBytes(&lanes));
        } else try std.testing.expectEqualSlices(u8, from[at..][0..size], std.mem.asBytes(&value));
        var to: [80]u8 = @splat(0);
        storeAs(T, to[at..][0..size], value);
        for (from, to, 0..) |byte, moved, i| try std.testing.expectEqual(if (i >= at and i < at + size) byte else 0, moved);
    };
}

test "[edge] - [bitmap]: isAscii sees a high bit at every byte position" {
    // Two blocks, a word, and single bytes.
    var text: [2 * 64 + 8 + 3]u8 = @splat('a');
    try std.testing.expect(isAscii(&text));
    for (0..text.len) |at| {
        text[at] = 0xc3;
        try std.testing.expect(!isAscii(&text));
        text[at] = 'a';
    }
    try std.testing.expect(isAscii(""));
}
