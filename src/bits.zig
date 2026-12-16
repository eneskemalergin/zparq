//! Bits and bytes, many at a time: bitmaps, levels as masks, short values as
//! one number, and the check of UTF-8.
//!
//! Bit `i` of a bitmap is bit `i % 8` of byte `i / 8`, the order that Parquet
//! bit-packing and Arrow validity bitmaps both use. Callers size the bitmaps so
//! that every bit range fits; debug builds assert it, and release builds do not
//! check it. A mask of levels has one bit for each of 64 entries.
//!
//! A short key is the leading bytes of a value as one integer. It stands for a
//! short value whole: two values of at most `short_key_width` bytes are equal
//! when their lengths and keys are.
//!
//! Whether a byte may stand in UTF-8 text depends on it and the three bytes
//! before it alone, so every rule is a comparison of a block with itself shifted
//! by one, two, and three places.

const std = @import("std");

// --- Bitmaps ---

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

// --- Levels as masks ---

/// Entries of one block, and bits of its mask.
pub const level_block = 64;

const LevelBlock = @Vector(level_block, u16);

/// Bit `i` is set where `levels[i] >= bound`. `levels` holds at most `level_block` entries.
pub fn atLeast(levels: []const u16, bound: u16) u64 {
    if (levels.len >= level_block) return @bitCast(@as(LevelBlock, levels[0..level_block].*) >= @as(LevelBlock, @splat(bound)));
    var mask: u64 = 0;
    for (levels, 0..) |level, i| mask |= @as(u64, @intFromBool(level >= bound)) << @intCast(i);
    return mask;
}

/// Bit `i` is set where `levels[i] <= bound`. `levels` holds at most `level_block` entries.
pub fn atMost(levels: []const u16, bound: u16) u64 {
    if (levels.len >= level_block) return @bitCast(@as(LevelBlock, levels[0..level_block].*) <= @as(LevelBlock, @splat(bound)));
    var mask: u64 = 0;
    for (levels, 0..) |level, i| mask |= @as(u64, @intFromBool(level <= bound)) << @intCast(i);
    return mask;
}

/// Number of entries of `levels` at or above `bound`.
pub fn countAtLeast(levels: []const u16, bound: u16) usize {
    var reached: usize = 0;
    var at: usize = 0;
    while (at < levels.len) : (at += level_block) reached += @popCount(atLeast(levels[at..@min(at + level_block, levels.len)], bound));
    return reached;
}

/// Number of entries of `levels` that are zero: the records that start among them.
pub fn countZeroLevels(levels: []const u16) usize {
    return levels.len - countAtLeast(levels, 1);
}

/// The index of the entry of `levels` that is the `nth` zero, counted from 1, or
/// `levels.len` when fewer are zero.
pub fn indexOfZeroLevel(levels: []const u16, nth: usize) usize {
    std.debug.assert(nth > 0);
    var left = nth;
    var at: usize = 0;
    while (at < levels.len) : (at += level_block) {
        var zeros = atMost(levels[at..@min(at + level_block, levels.len)], 0);
        const found = @popCount(zeros);
        if (found < left) {
            left -= found;
            continue;
        }
        while (left > 1) : (left -= 1) zeros &= zeros - 1;
        return at + @ctz(zeros);
    }
    return levels.len;
}

/// Copies `levels`, none of which passes 255, to as many bytes.
pub fn narrowLevels(bytes: []u8, levels: []const u16) void {
    std.debug.assert(bytes.len == levels.len);
    var at: usize = 0;
    while (at + level_block <= levels.len) : (at += level_block) bytes[at..][0..level_block].* = @as(@Vector(level_block, u8), @truncate(@as(LevelBlock, levels[at..][0..level_block].*)));
    for (bytes[at..], levels[at..]) |*byte, level| byte.* = @truncate(level);
}

/// The bits of `values` that `kept` marks, moved together at the low end.
pub fn pack(values: u64, kept: u64) u64 {
    if (kept == std.math.maxInt(u64)) return values;
    var result: u64 = 0;
    var size: u32 = 0;
    var left = kept;
    while (left != 0) {
        // One run of kept bits at a time. The run is shorter than the word here.
        const from = @ctz(left);
        const run = @ctz(~(left >> @intCast(from)));
        const ones = (@as(u64, 1) << @intCast(run)) - 1;
        result |= ((values >> @intCast(from)) & ones) << @intCast(size);
        size += run;
        left &= ~(ones << @intCast(from));
    }
    return result;
}

// --- Short keys ---

/// Bytes that a key holds.
pub const short_key_width = 16;

/// The first `short_key_width` bytes of `value` as a big-endian integer, with zeros after a
/// shorter value. Keys that differ order as the values do, byte by byte.
pub fn shortKey(value: []const u8) u128 {
    return switch (value.len) {
        0 => 0,
        1...3 => blk: {
            var short: u32 = 0;
            for (value) |byte| short = short << 8 | byte;
            break :blk @as(u128, short) << @intCast(8 * (short_key_width - value.len));
        },
        // Two loads that overlap where the value is shorter than both together.
        4...7 => @as(u128, std.mem.readInt(u32, value[0..4], .big)) << 96 |
            @as(u128, std.mem.readInt(u32, value[value.len - 4 ..][0..4], .big)) << @intCast(8 * (short_key_width - value.len)),
        8...15 => @as(u128, std.mem.readInt(u64, value[0..8], .big)) << 64 |
            @as(u128, std.mem.readInt(u64, value[value.len - 8 ..][0..8], .big)) << @intCast(8 * (short_key_width - value.len)),
        else => std.mem.bigToNative(u128, loadAs(u128, value[0..short_key_width])),
    };
}

// --- UTF-8 ---

const utf8_block = 32;
const Utf8Block = @Vector(utf8_block, u8);
/// The bytes before a block that its check reads.
const utf8_reach = 3;

fn splatByte(byte: u8) Utf8Block {
    return @splat(byte);
}

fn maskOf(condition: @Vector(utf8_block, bool)) Utf8Block {
    return @select(u8, condition, splatByte(0xff), splatByte(0));
}

/// Nonzero where a byte of the block at `window[utf8_reach..]` breaks a rule. The block's
/// last characters may be incomplete; the block after it, or `endsWhole`, finds that.
fn utf8Faults(window: *const [utf8_reach + utf8_block]u8) Utf8Block {
    const bytes: Utf8Block = window[3..][0..utf8_block].*;
    const before1: Utf8Block = window[2..][0..utf8_block].*;
    const before2: Utf8Block = window[1..][0..utf8_block].*;
    const before3: Utf8Block = window[0..][0..utf8_block].*;
    // A lead byte of a character of n bytes is followed by n - 1 continuation bytes,
    // and a continuation byte stands nowhere else.
    const due = maskOf(before1 >= splatByte(0xc0)) | maskOf(before2 >= splatByte(0xe0)) | maskOf(before3 >= splatByte(0xf0));
    const continuation = maskOf(bytes & splatByte(0xc0) == splatByte(0x80));
    // Lead bytes that no character has: overlong two-byte forms, and past U+10FFFF.
    const lead = maskOf(bytes & splatByte(0xfe) == splatByte(0xc0)) | maskOf(bytes >= splatByte(0xf5));
    // Second bytes that make an overlong form, a surrogate, or a value past U+10FFFF.
    const second = (maskOf(before1 == splatByte(0xe0)) & maskOf(bytes < splatByte(0xa0))) |
        (maskOf(before1 == splatByte(0xed)) & maskOf(bytes >= splatByte(0xa0))) |
        (maskOf(before1 == splatByte(0xf0)) & maskOf(bytes < splatByte(0x90))) |
        (maskOf(before1 == splatByte(0xf4)) & maskOf(bytes >= splatByte(0x90)));
    return (due ^ continuation) | lead | second;
}

/// Whether the last character of `bytes`, which holds at least `utf8_reach` bytes, is whole.
fn endsWhole(bytes: []const u8) bool {
    const last = bytes[bytes.len - utf8_reach ..][0..utf8_reach];
    return last[2] < 0xc0 and last[1] < 0xe0 and last[0] < 0xf0;
}

/// Whether `bytes` is valid UTF-8: the same answer as `std.unicode.utf8ValidateSlice`.
pub fn isUtf8(bytes: []const u8) bool {
    // The first two blocks, with zeros before them and after the end of a short text.
    var first: [utf8_reach + 2 * utf8_block]u8 = @splat(0);
    const head = @min(2 * utf8_block, bytes.len);
    @memcpy(first[utf8_reach..][0..head], bytes[0..head]);
    if (@reduce(.Or, utf8Faults(first[0 .. utf8_reach + utf8_block])) != 0) return false;
    if (head > utf8_block and @reduce(.Or, utf8Faults(first[utf8_block..][0 .. utf8_reach + utf8_block])) != 0) return false;
    if (bytes.len == head) return endsWhole(first[0 .. utf8_reach + head]);

    var i: usize = 2 * utf8_block;
    while (i + 4 * utf8_block <= bytes.len) {
        // Text that is ASCII for a while needs no more than its high bits.
        const block: @Vector(4 * utf8_block, u8) = bytes[i..][0 .. 4 * utf8_block].*;
        if (@reduce(.Or, block) < 0x80) {
            if (!endsWhole(bytes[0..i])) return false;
            i += 4 * utf8_block;
            continue;
        }
        var found = splatByte(0);
        for (0..4) |_| {
            found |= utf8Faults(bytes[i - utf8_reach ..][0 .. utf8_reach + utf8_block]);
            i += utf8_block;
        }
        if (@reduce(.Or, found) != 0) return false;
    }
    while (i + utf8_block <= bytes.len) : (i += utf8_block) {
        if (@reduce(.Or, utf8Faults(bytes[i - utf8_reach ..][0 .. utf8_reach + utf8_block])) != 0) return false;
    }
    // The last block may cover bytes that were checked; checking them again is the same.
    if (i < bytes.len and @reduce(.Or, utf8Faults(bytes[bytes.len - utf8_block - utf8_reach ..][0 .. utf8_reach + utf8_block])) != 0) return false;
    return endsWhole(bytes);
}

// --- Tests ---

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

test "[property] - [levels]: masks, counts, and packed bits match an entry-by-entry reference" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var buffer: [200]u16 = undefined;
    for (0..400) |round| {
        const levels = buffer[0..random.uintAtMost(usize, buffer.len)];
        // Mostly zeros, mostly nonzero, or even.
        for (levels) |*level| level.* = if (random.uintLessThan(usize, 10) < round % 10) 0 else random.uintLessThan(u16, 5);
        const bound = random.uintLessThan(u16, 6);
        var reached: usize = 0;
        var zeros: usize = 0;
        for (levels, 0..) |level, i| {
            reached += @intFromBool(level >= bound);
            if (level != 0) continue;
            zeros += 1;
            try std.testing.expectEqual(i, indexOfZeroLevel(levels, zeros));
        }
        try std.testing.expectEqual(levels.len, indexOfZeroLevel(levels, zeros + 1));
        try std.testing.expectEqual(reached, countAtLeast(levels, bound));
        try std.testing.expectEqual(zeros, countZeroLevels(levels));
        var bytes: [buffer.len]u8 = undefined;
        narrowLevels(bytes[0..levels.len], levels);
        for (bytes[0..levels.len], levels) |byte, level| try std.testing.expectEqual(level, byte);
        const first = levels[0..@min(level_block, levels.len)];
        for (first, 0..) |level, i| {
            try std.testing.expectEqual(level >= bound, atLeast(first, bound) >> @intCast(i) & 1 == 1);
            try std.testing.expectEqual(level <= bound, atMost(first, bound) >> @intCast(i) & 1 == 1);
        }
        const values = random.int(u64);
        const kept = switch (round % 4) {
            0 => std.math.maxInt(u64),
            1 => random.int(u64),
            2 => random.int(u64) | random.int(u64) | random.int(u64),
            else => atLeast(first, bound),
        };
        var expected: u64 = 0;
        var size: u32 = 0;
        for (0..64) |i| {
            if (kept >> @intCast(i) & 1 == 0) continue;
            expected |= (values >> @intCast(i) & 1) << @intCast(size);
            size += 1;
        }
        try std.testing.expectEqual(expected, pack(values, kept));
    }
}

test "[edge] - [short key]: a key holds the leading bytes of a value of any length" {
    var value: [20]u8 = undefined;
    for (&value, 0..) |*byte, i| byte.* = @intCast(0xf0 - 11 * i);
    for (0..value.len + 1) |len| {
        var expected: [short_key_width]u8 = @splat(0);
        const held = @min(len, short_key_width);
        @memcpy(expected[0..held], value[0..held]);
        try std.testing.expectEqual(std.mem.readInt(u128, &expected, .big), shortKey(value[0..len]));
    }
}

/// Compares `isUtf8` with the standard library on `text` behind `before` and in front of
/// `after` bytes of ASCII.
fn expectAsStandard(text: []const u8, before: usize, after: usize) !void {
    var buffer: [160]u8 = @splat('a');
    @memcpy(buffer[before..][0..text.len], text);
    const whole = buffer[0 .. before + text.len + after];
    try std.testing.expectEqual(std.unicode.utf8ValidateSlice(whole), isUtf8(whole));
}

test "[property] - [utf8]: every lead byte is judged as the standard library does with each kind of byte after it" {
    // The second bytes on both sides of every place where a rule changes.
    const seconds = [_]u8{ 0x00, 0x7f, 0x80, 0x8f, 0x90, 0x9f, 0xa0, 0xbf, 0xc0, 0xff };
    for (0..256) |lead| for (seconds) |second| {
        const text = [_]u8{ @intCast(lead), second, 0x80, 0x80 };
        // Alone, and across the first two blocks.
        for (1..5) |len| try expectAsStandard(text[0..len], if (len % 2 == 0) 0 else 30, 0);
        try expectAsStandard(&text, 30, 40);
    };
}

test "[edge] - [utf8]: characters and faults are seen at every offset of a block" {
    const texts = [_][]const u8{
        "é",
        "€",
        "\u{10ffff}",
        "\u{d7ff}\u{e000}",
        "\xc3",
        "\xe2\x82",
        "\xf0\x9f\x98",
        "\x80",
        "\xc0\x80",
        "\xe0\x9f\xbf",
        "\xed\xa0\x80",
        "\xf0\x8f\xbf\xbf",
        "\xf4\x90\x80\x80",
        "\xf5\x80\x80\x80",
        "é\xa9",
        "\xe2\x82\xc3\xa9",
    };
    for (texts) |text| for (0..70) |before| {
        try expectAsStandard(text, before, 0);
        try expectAsStandard(text, before, 70);
    };
}

test "[property] - [utf8]: random text with random damage is judged as the standard library does" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var buffer: [700]u8 = undefined;
    var valid: usize = 0;
    for (0..500) |_| {
        var len: usize = 0;
        const target = random.uintLessThan(usize, 600);
        const ascii = random.boolean();
        while (len < target) {
            const limit: u21 = if (ascii and random.uintLessThan(u8, 50) != 0) 0x80 else ([_]u21{ 0x80, 0x800, 0x10000, 0x110000 })[random.uintLessThan(usize, 4)];
            const character = random.uintLessThan(u21, limit);
            if (character >= 0xd800 and character < 0xe000) continue;
            len += try std.unicode.utf8Encode(character, buffer[len..]);
        }
        const text = buffer[0..len];
        try std.testing.expect(isUtf8(text));
        if (len == 0) continue;
        text[random.uintLessThan(usize, len)] = random.int(u8);
        const cut = text[0..random.uintLessThan(usize, len + 1)];
        valid += @intFromBool(isUtf8(cut));
        try std.testing.expectEqual(std.unicode.utf8ValidateSlice(cut), isUtf8(cut));
    }
    try std.testing.expect(valid > 0 and valid < 500);
}
