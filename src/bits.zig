//! Bits and bytes, many at a time: bitmaps, levels as masks, short values as one number, and the
//! check of UTF-8. Internal.
//!
//! Bit `i` of a bitmap is bit `i % 8` of byte `i / 8`, as in Parquet's bit packing and in Arrow.
//! Debug builds assert that a bitmap holds the range that a caller names, and release builds assume
//! it. A mask has a bit for each of at most `level_block` levels.
//!
//! A short key is the first `short_key_width` bytes of a value as a big-endian number. Keys order
//! as their values do, and two values no longer than a key are equal when their lengths and keys
//! are.

const std = @import("std");

// --- Bitmaps ---

pub fn get(bits: []const u8, index: usize) bool {
    return (bits[index >> 3] >> @intCast(index & 7)) & 1 == 1;
}

pub fn set(bits: []u8, index: usize, value: bool) void {
    const mask = @as(u8, 1) << @intCast(index & 7);
    if (value) bits[index >> 3] |= mask else bits[index >> 3] &= ~mask;
}

pub fn fillBytes(bytes: []u8, value: u8) void {
    inline for (.{ 64, 16, 4, 1 }) |lanes| {
        if (bytes.len >= lanes) {
            const wide: [lanes]u8 = @splat(value);
            var i: usize = 0;
            while (i + lanes < bytes.len) : (i += lanes) {
                bytes[i..][0..lanes].* = wide;
                asm volatile ("");
            }
            bytes[bytes.len - lanes ..][0..lanes].* = wide;
            return;
        }
    }
}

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

pub fn spread(out: []u8, bits: []const u8, start: usize) void {
    const Bytes = @Vector(64, u8);
    var i: usize = 0;
    while (i + 64 <= out.len) : (i += 64) out[i..][0..64].* = @select(u8, @as(@Vector(64, bool), @bitCast(load64(bits, start + i))), @as(Bytes, @splat(1)), @as(Bytes, @splat(0)));
    for (out[i..], start + i..) |*byte, at| byte.* = @intFromBool(get(bits, at));
}

pub inline fn loadAs(comptime T: type, bytes: *const [@sizeOf(T)]u8) T {
    return @as(*align(1) const T, @ptrCast(bytes)).*;
}

pub inline fn storeAs(comptime T: type, bytes: *[@sizeOf(T)]u8, value: T) void {
    @as(*align(1) T, @ptrCast(bytes)).* = value;
}

pub fn loadBytes(bytes: []const u8, at: usize, width: usize) u64 {
    std.debug.assert(width > 0 and width <= 8 and at + width <= bytes.len);
    const unused: u6 = @intCast(64 - 8 * width);
    if (at + 8 <= bytes.len) return std.mem.readInt(u64, bytes[at..][0..8], .little) << unused >> unused;
    if (at + width >= 8) return std.mem.readInt(u64, bytes[at + width - 8 ..][0..8], .little) >> unused;
    var word: u64 = 0;
    for (bytes[at..][0..width], 0..) |byte, i| word |= @as(u64, byte) << @intCast(8 * i);
    return word;
}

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

pub fn move(bits: []u8, to: usize, from: usize, len: usize) void {
    std.debug.assert(to <= from and from + len <= bits.len * 8);
    var k: usize = 0;
    while (k < len) : (k += 64) store(bits, to + k, load64(bits, from + k), @min(64, len - k));
}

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

pub fn largest(comptime T: type, values: []const T) T {
    const lanes = 64 / @sizeOf(T);
    var most: @Vector(lanes, T) = @splat(0);
    var i: usize = 0;
    while (i + lanes <= values.len) : (i += lanes) most = @max(most, @as(@Vector(lanes, T), values[i..][0..lanes].*));
    var result = @reduce(.Max, most);
    for (values[i..]) |value| result = @max(result, value);
    return result;
}

pub fn ascends(comptime T: type, values: []align(1) const T) bool {
    const lanes = 64 / @sizeOf(T);
    const Lanes = @Vector(lanes, T);
    var falls: @Vector(lanes, bool) = @splat(false);
    var i: usize = 0;
    while (i + lanes < values.len) : (i += lanes) {
        const here = loadAs(Lanes, @ptrCast(values[i..][0..lanes]));
        const next = loadAs(Lanes, @ptrCast(values[i + 1 ..][0..lanes]));
        falls = @select(bool, next < here, @as(@Vector(lanes, bool), @splat(true)), falls);
    }
    if (@reduce(.Or, falls)) return false;
    while (i + 1 < values.len) : (i += 1) if (values[i + 1] < values[i]) return false;
    return true;
}

// --- Levels as masks ---

pub const level_block = 64;

const LevelBlock = @Vector(level_block, u16);

pub fn atLeast(levels: []const u16, bound: u16) u64 {
    if (levels.len >= level_block) return @bitCast(@as(LevelBlock, levels[0..level_block].*) >= @as(LevelBlock, @splat(bound)));
    var mask: u64 = 0;
    for (levels, 0..) |level, i| mask |= @as(u64, @intFromBool(level >= bound)) << @intCast(i);
    return mask;
}

pub fn atMost(levels: []const u16, bound: u16) u64 {
    if (levels.len >= level_block) return @bitCast(@as(LevelBlock, levels[0..level_block].*) <= @as(LevelBlock, @splat(bound)));
    var mask: u64 = 0;
    for (levels, 0..) |level, i| mask |= @as(u64, @intFromBool(level <= bound)) << @intCast(i);
    return mask;
}

pub fn countAtLeast(levels: []const u16, bound: u16) usize {
    var reached: usize = 0;
    var at: usize = 0;
    while (at < levels.len) : (at += level_block) reached += @popCount(atLeast(levels[at..@min(at + level_block, levels.len)], bound));
    return reached;
}

pub fn countZeroLevels(levels: []const u16) usize {
    return levels.len - countAtLeast(levels, 1);
}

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

pub fn narrowLevels(bytes: []u8, levels: []const u16) void {
    std.debug.assert(bytes.len == levels.len);
    var at: usize = 0;
    while (at + level_block <= levels.len) : (at += level_block) bytes[at..][0..level_block].* = @as(@Vector(level_block, u8), @truncate(@as(LevelBlock, levels[at..][0..level_block].*)));
    for (bytes[at..], levels[at..]) |*byte, level| byte.* = @truncate(level);
}

pub fn pack(values: u64, kept: u64) u64 {
    if (kept == std.math.maxInt(u64)) return values;
    var result: u64 = 0;
    var size: u32 = 0;
    var left = kept;
    while (left != 0) {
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

pub const short_key_width = 16;

pub fn shortKey(value: []const u8) u128 {
    return switch (value.len) {
        0 => 0,
        1...3 => blk: {
            var short: u32 = 0;
            for (value) |byte| short = short << 8 | byte;
            break :blk @as(u128, short) << @intCast(8 * (short_key_width - value.len));
        },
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
const utf8_reach = 3;

fn splatByte(byte: u8) Utf8Block {
    return @splat(byte);
}

fn maskOf(condition: @Vector(utf8_block, bool)) Utf8Block {
    return @select(u8, condition, splatByte(0xff), splatByte(0));
}

fn utf8Faults(window: *const [utf8_reach + utf8_block]u8) Utf8Block {
    const bytes: Utf8Block = window[3..][0..utf8_block].*;
    const before1: Utf8Block = window[2..][0..utf8_block].*;
    const before2: Utf8Block = window[1..][0..utf8_block].*;
    const before3: Utf8Block = window[0..][0..utf8_block].*;
    const due = maskOf(before1 >= splatByte(0xc0)) | maskOf(before2 >= splatByte(0xe0)) | maskOf(before3 >= splatByte(0xf0));
    const continuation = maskOf(bytes & splatByte(0xc0) == splatByte(0x80));
    const lead = maskOf(bytes & splatByte(0xfe) == splatByte(0xc0)) | maskOf(bytes >= splatByte(0xf5));
    const second = (maskOf(before1 == splatByte(0xe0)) & maskOf(bytes < splatByte(0xa0))) |
        (maskOf(before1 == splatByte(0xed)) & maskOf(bytes >= splatByte(0xa0))) |
        (maskOf(before1 == splatByte(0xf0)) & maskOf(bytes < splatByte(0x90))) |
        (maskOf(before1 == splatByte(0xf4)) & maskOf(bytes >= splatByte(0x90)));
    return (due ^ continuation) | lead | second;
}

fn endsWhole(bytes: []const u8) bool {
    const last = bytes[bytes.len - utf8_reach ..][0..utf8_reach];
    return last[2] < 0xc0 and last[1] < 0xe0 and last[0] < 0xf0;
}

pub fn isUtf8(bytes: []const u8) bool {
    var first: [utf8_reach + 2 * utf8_block]u8 = @splat(0);
    const head = @min(2 * utf8_block, bytes.len);
    @memcpy(first[utf8_reach..][0..head], bytes[0..head]);
    if (@reduce(.Or, utf8Faults(first[0 .. utf8_reach + utf8_block])) != 0) return false;
    if (head > utf8_block and @reduce(.Or, utf8Faults(first[utf8_block..][0 .. utf8_reach + utf8_block])) != 0) return false;
    if (bytes.len == head) return endsWhole(first[0 .. utf8_reach + head]);

    var i: usize = 2 * utf8_block;
    while (i + 4 * utf8_block <= bytes.len) {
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
    if (i < bytes.len and @reduce(.Or, utf8Faults(bytes[bytes.len - utf8_block - utf8_reach ..][0 .. utf8_reach + utf8_block])) != 0) return false;
    return endsWhole(bytes);
}

// --- Tests ---

test "[property] - [bitmap]: copy, fill, and count match a bit-by-bit reference" {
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

fn expectAsStandard(text: []const u8, before: usize, after: usize) !void {
    var buffer: [160]u8 = @splat('a');
    @memcpy(buffer[before..][0..text.len], text);
    const whole = buffer[0 .. before + text.len + after];
    try std.testing.expectEqual(std.unicode.utf8ValidateSlice(whole), isUtf8(whole));
}

test "[property] - [utf8]: every lead byte is judged as the standard library does with each kind of byte after it" {
    const seconds = [_]u8{ 0x00, 0x7f, 0x80, 0x8f, 0x90, 0x9f, 0xa0, 0xbf, 0xc0, 0xff };
    for (0..256) |lead| for (seconds) |second| {
        const text = [_]u8{ @intCast(lead), second, 0x80, 0x80 };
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
