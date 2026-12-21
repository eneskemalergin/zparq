//! The encodings of values in a page: the RLE/bit-packed hybrid, PLAIN byte arrays, dictionaries,
//! the delta encodings, the reading of ALP, and the writing of BYTE_STREAM_SPLIT. `decode.zig`
//! reads values of a fixed width. Internal.
//!
//! A decoder borrows its input and gives any number of values in a step, or one vector in the case
//! of ALP. What it reads is checked against the bytes that remain, so input that ends early, a
//! value wider than its bit width, and an index past a dictionary's end fail with `CorruptPage`.
//!
//! An encoder takes the PLAIN bytes that the writer has collected, and assumes that they are well
//! formed. `DictionaryBuilder` numbers the values of a chunk in the order of their first use. Two
//! of them are the same when their bytes are, so -0.0 and 0.0 are not.

const std = @import("std");
const builtin = @import("builtin");

const bits = @import("bits.zig");
const thrift = @import("thrift.zig");

// --- RLE and bit packing ---

const Error = error{CorruptPage};

pub const max_bit_width = 32;

const Repeated = struct { value: u32, count: usize };

pub const RleDecoder = struct {
    bytes: []const u8,
    pos: usize = 0,
    bit_width: u6,
    run_left: u64 = 0,
    bit_packed: bool = false,
    rle_value: u32 = 0,
    bit_pos: usize = 0,
    more: usize = 0,

    pub fn init(bytes: []const u8, bit_width: u8) Error!RleDecoder {
        if (bit_width > max_bit_width) return error.CorruptPage;
        return .{ .bytes = bytes, .bit_width = @intCast(bit_width) };
    }

    pub fn nextByte(d: *const RleDecoder) usize {
        return if (d.run_left > 0 and d.bit_packed) d.bit_pos / 8 else d.pos;
    }

    pub fn goOn(d: *RleDecoder, bytes: []const u8, more: usize) void {
        const passed = d.nextByte();
        d.bytes = bytes;
        d.more = more;
        d.pos -= passed;
        d.bit_pos -|= 8 * passed;
    }

    pub fn decode(d: *RleDecoder, comptime T: type, out: []T) Error!void {
        var filled: usize = 0;
        while (filled < out.len) {
            if (d.run_left == 0) try d.nextRun();
            const n: usize = @intCast(@min(d.run_left, out.len - filled));
            const dest = out[filled..][0..n];
            if (d.bit_packed) {
                d.readPackedRun(T, dest);
            } else {
                fillRun(T, dest, @truncate(d.rle_value));
            }
            d.run_left -= n;
            filled += n;
        }
    }

    pub fn takeRepeated(d: *RleDecoder, max: usize) Error!?Repeated {
        if (max == 0) return null;
        while (d.run_left == 0) try d.nextRun();
        if (d.bit_packed) return null;
        const n: usize = @intCast(@min(d.run_left, max));
        d.run_left -= n;
        return .{ .value = d.rle_value, .count = n };
    }

    pub fn skip(d: *RleDecoder, count: usize) Error!void {
        var left = count;
        while (left > 0) {
            if (d.run_left == 0) try d.nextRun();
            const n: usize = @intCast(@min(d.run_left, left));
            if (d.bit_packed) d.bit_pos += n * d.bit_width;
            d.run_left -= n;
            left -= n;
        }
    }

    inline fn nextRun(d: *RleDecoder) Error!void {
        const header = try readUleb32(d.bytes, &d.pos);
        const count: u64 = header >> 1;
        if (count == 0) return error.CorruptPage;
        d.bit_packed = header & 1 == 1;
        if (d.bit_packed) {
            const size = count * d.bit_width;
            const present: u64 = d.bytes.len - d.pos + d.more;
            if (size > present + d.bit_width) return error.CorruptPage;
            d.run_left = if (size <= present) 8 * count else 8 * present / d.bit_width;
            d.bit_pos = 8 * d.pos;
            d.pos += @intCast(@min(size, present));
        } else {
            const value_bytes = (@as(usize, d.bit_width) + 7) / 8;
            if (value_bytes > d.bytes.len - d.pos) return error.CorruptPage;
            const value = bits.load64(d.bytes, 8 * d.pos) & ((@as(u64, 1) << @intCast(8 * value_bytes)) - 1);
            if (value >> d.bit_width != 0) return error.CorruptPage;
            d.rle_value = @intCast(value);
            d.run_left = count;
            d.pos += value_bytes;
        }
    }

    fn readPackedRun(d: *RleDecoder, comptime T: type, dest: []T) void {
        if (d.bit_width == 0) return bits.fillBytes(std.mem.sliceAsBytes(dest), 0);
        var i: usize = 0;
        while (i < dest.len and d.bit_pos % 8 != 0) : (i += 1) dest[i] = @truncate(d.readPacked());
        switch (d.bit_width) {
            inline 1...max_bit_width => |width| {
                const rest = d.bytes[d.bit_pos >> 3 ..];
                const groups = if (rest.len < loadSize(width)) 0 else @min((dest.len - i) / 8, (rest.len - loadSize(width)) / width + 1);
                for (0..groups) |group| unpack8(width, T, rest[group * width ..], dest[i + 8 * group ..][0..8]);
                i += 8 * groups;
                d.bit_pos += 8 * groups * width;
            },
            else => unreachable,
        }
        while (i < dest.len) : (i += 1) dest[i] = @truncate(d.readPacked());
    }

    fn readPacked(d: *RleDecoder) u32 {
        defer d.bit_pos += d.bit_width;
        const mask = (@as(u64, 1) << d.bit_width) - 1;
        return @intCast(bits.load64(d.bytes, d.bit_pos) & mask);
    }
};

fn fillRun(comptime T: type, dest: []T, value: T) void {
    const splat: @Vector(8, T) = @splat(value);
    var i: usize = 0;
    while (i + 8 <= dest.len) : (i += 8) dest[i..][0..8].* = splat;
    while (i < dest.len) : (i += 1) dest[i] = value;
}

const has_wide_shuffles = builtin.cpu.arch == .x86_64 and builtin.cpu.has(.x86, .avx2);

fn loadSize(comptime width: comptime_int) comptime_int {
    if (width <= 4) return 4;
    return if (has_wide_shuffles and width <= 25) width / 2 + 16 else 7 * width / 8 + 8;
}

fn unpack8(comptime width: comptime_int, comptime T: type, bytes: []const u8, out: *[8]T) void {
    if (width <= 4 or (has_wide_shuffles and width <= 25)) {
        comptime var shifts: [8]u5 = undefined;
        const words: @Vector(8, u32) = if (width <= 4) blk: {
            inline for (&shifts, 0..) |*shift, j| shift.* = j * width;
            break :blk @splat(std.mem.readInt(u32, bytes[0..4], .little));
        } else blk: {
            const halves: [2][16]u8 = .{ bytes[0..16].*, bytes[width / 2 ..][0..16].* };
            comptime var order: [32]i32 = undefined;
            inline for (&shifts, 0..) |*shift, j| {
                const half = j / 4;
                const bit = j * width - half * (width / 2) * 8;
                shift.* = bit % 8;
                inline for (0..4) |k| order[4 * j + k] = 16 * half + bit / 8 + k;
            }
            break :blk @bitCast(@shuffle(u8, bits.loadAs(@Vector(32, u8), @ptrCast(&halves)), undefined, order));
        };
        const values = words >> @as(@Vector(8, u5), shifts) & @as(@Vector(8, u32), @splat((1 << width) - 1));
        out.* = @as(@Vector(8, T), if (T == u32) values else @truncate(values));
        return;
    }
    const mask: u64 = (@as(u64, 1) << width) - 1;
    inline for (0..8) |j| {
        const bit = j * width;
        const word = std.mem.readInt(u64, bytes[bit >> 3 ..][0..8], .little);
        out[j] = @truncate((word >> (bit & 7)) & mask);
    }
}

pub fn decodeBitsFrom(d: *RleDecoder, out: []u8, start: usize, count: usize) Error!usize {
    var done: usize = 0;
    var ones: usize = 0;
    while (done < count) {
        if (d.run_left == 0) try d.nextRun();
        const n: usize = @intCast(@min(d.run_left, count - done));
        if (d.bit_packed) {
            bits.copy(out, start + done, d.bytes, d.bit_pos, n);
            ones += bits.count(d.bytes, d.bit_pos, n);
            d.bit_pos += n;
        } else {
            bits.fill(out, start + done, n, d.rle_value == 1);
            if (d.rle_value == 1) ones += n;
        }
        d.run_left -= n;
        done += n;
    }
    return ones;
}

pub const MsbDecoder = struct {
    bytes: []const u8,
    bit_width: u8,
    bit_pos: usize = 0,

    pub fn init(bytes: []const u8, bit_width: u8) Error!MsbDecoder {
        if (bit_width > max_bit_width) return error.CorruptPage;
        return .{ .bytes = bytes, .bit_width = bit_width };
    }

    pub fn decode(d: *MsbDecoder, comptime T: type, out: []T) Error!void {
        const width: usize = d.bit_width;
        const total = std.math.add(usize, d.bit_pos, std.math.mul(usize, out.len, width) catch return error.CorruptPage) catch return error.CorruptPage;
        if (total > d.bytes.len * 8) return error.CorruptPage;
        for (out) |*slot| {
            var value: u32 = 0;
            for (0..width) |_| {
                const byte = d.bytes[d.bit_pos >> 3];
                const b: u1 = @truncate(byte >> @intCast(7 - (d.bit_pos & 7)));
                value = (value << 1) | b;
                d.bit_pos += 1;
            }
            slot.* = @truncate(value);
        }
    }
};

pub fn checkCount(bytes: []const u8, bit_width: u8, count: usize) Error!void {
    var runs: RleDecoder = try .init(bytes, bit_width);
    var total: u64 = 0;
    while (runs.pos < bytes.len and total < count) : (total += runs.run_left) try runs.nextRun();
    const padded = runs.bit_packed and total > count;
    if ((total != count and !padded) or !std.mem.allEqual(u8, bytes[runs.pos..], 0)) return error.CorruptPage;
}

pub fn bitWidth(max_value: u64) u8 {
    return @intCast(64 - @clz(max_value));
}

pub fn encodeHybrid(comptime T: type, out: *std.Io.Writer, values: []const T, bit_width: u8) std.Io.Writer.Error!void {
    const threshold = minRleRun(bit_width);
    var i: usize = 0;
    while (i < values.len) {
        var end = runStart(T, values, i, threshold);
        if (end == i) {
            const run = equalRun(T, values[i..]);
            try writeRleRun(out, values[i], run, bit_width);
            i += run;
            continue;
        }
        while (end < values.len and (end - i) % 8 != 0) end = runStart(T, values, std.mem.alignForward(usize, end - i, 8) + i, threshold);
        try writePackedRun(out, values[i..end], bit_width);
        i = end;
    }
}

pub fn encodeHybridRun(out: *std.Io.Writer, value: u16, count: usize, bit_width: u8) std.Io.Writer.Error!void {
    if (count >= minRleRun(bit_width)) return writeRleRun(out, value, count, bit_width);
    var values: [24]u16 = undefined;
    @memset(values[0..count], value);
    return encodeHybrid(u16, out, values[0..count], bit_width);
}

fn minRleRun(bit_width: u8) usize {
    return @max(8, 24 / @max(1, @as(usize, bit_width)));
}

const run_step = 64;

fn runStart(comptime T: type, values: []const T, from: usize, length: usize) usize {
    const pairs = length - 1;
    var at = from;
    while (at + run_step < values.len) : (at += run_step - pairs + 1) {
        const here: @Vector(run_step, T) = values[at..][0..run_step].*;
        const next: @Vector(run_step, T) = values[at + 1 ..][0..run_step].*;
        var equal: u64 = @bitCast(here == next);
        var held: usize = 1;
        while (held < pairs) {
            const more = @min(held, pairs - held);
            equal &= equal >> @intCast(more);
            held += more;
        }
        if (equal != 0) return at + @ctz(equal);
    }
    while (at + length <= values.len) {
        const run = equalRun(T, values[at..][0..length]);
        if (run == length) return at;
        at += run;
    }
    return values.len;
}

fn equalRun(comptime T: type, values: []const T) usize {
    var n: usize = 1;
    while (n + run_step <= values.len) : (n += run_step) {
        const equal: u64 = @bitCast(@as(@Vector(run_step, T), values[n..][0..run_step].*) == @as(@Vector(run_step, T), @splat(values[0])));
        if (equal != std.math.maxInt(u64)) return n + @ctz(~equal);
    }
    while (n < values.len and values[n] == values[0]) n += 1;
    return n;
}

const writeUleb = thrift.writeUleb;
const writeZigzag = thrift.writeZigzag;

fn writeRleRun(out: *std.Io.Writer, value: anytype, count: usize, bit_width: u8) std.Io.Writer.Error!void {
    try writeUleb(out, @as(u64, count) << 1);
    const word: u32 = @intCast(value);
    for (0..(@as(usize, bit_width) + 7) / 8) |byte| {
        try out.writeByte(@truncate(word >> @intCast(8 * byte)));
    }
}

const BooleanError = std.Io.Writer.Error || std.mem.Allocator.Error || error{PageTooLarge};

pub fn encodeBooleans(allocator: std.mem.Allocator, out: *std.Io.Writer.Allocating, plain: []const u8, count: usize) BooleanError!void {
    const values = try allocator.alloc(u8, count);
    defer allocator.free(values);
    for (values, 0..) |*value, i| value.* = (plain[i / 8] >> @intCast(i % 8)) & 1;
    const start = out.written().len;
    try out.writer.writeInt(u32, 0, .little);
    try encodeHybrid(u8, &out.writer, values, 1);
    const length = std.math.cast(u32, out.written().len - start - 4) orelse return error.PageTooLarge;
    std.mem.writeInt(u32, out.written()[start..][0..4], length, .little);
}

fn writePackedRun(out: *std.Io.Writer, values: anytype, bit_width: u8) std.Io.Writer.Error!void {
    const groups = (values.len + 7) / 8;
    try writeUleb(out, (@as(u64, groups) << 1) | 1);
    const length = groups * bit_width;
    const dst = try out.writableSliceGreedy(length);
    switch (bit_width) {
        0 => {},
        1...8 => packGroups(u64, dst, values, bit_width),
        9...16 => packGroups(u128, dst, values, bit_width),
        else => packGroups(u256, dst, values, bit_width),
    }
    out.advance(length);
}

fn packGroups(comptime Packed: type, dst: []u8, values: anytype, width: usize) void {
    const T = @typeInfo(@TypeOf(values)).pointer.child;
    var at: usize = 0;
    var i: usize = 0;
    while (i < values.len) : (i += 8) {
        var group: [8]T = @splat(0);
        if (i + 8 <= values.len) group = values[i..][0..8].* else @memcpy(group[0 .. values.len - i], values[i..]);
        std.debug.assert(@as(u64, @reduce(.Max, @as(@Vector(8, T), group))) >> @intCast(width) == 0);
        const word = std.mem.toBytes(std.mem.nativeToLittle(Packed, packGroup(Packed, T, group, @intCast(width))));
        if (at + word.len <= dst.len) dst[at..][0..word.len].* = word else @memcpy(dst[at..][0..width], word[0..width]);
        at += width;
    }
}

inline fn packGroup(comptime Packed: type, comptime T: type, group: [8]T, width: u6) Packed {
    const values: @Vector(8, T) = group;
    if (Packed == u64) {
        const bytes: u64 = @bitCast(@as(@Vector(8, u8), @truncate(values)));
        const pairs = (bytes & 0x00ff00ff00ff00ff) | (bytes & 0xff00ff00ff00ff00) >> (8 - width);
        const fours = (pairs & 0x0000ffff0000ffff) | (pairs & 0xffff0000ffff0000) >> (16 - 2 * width);
        return (fours & 0x00000000ffffffff) | (fours & 0xffffffff00000000) >> (32 - 4 * width);
    }
    if (Packed == u128) {
        const halves: [2]u64 = @as(@Vector(2, u64), @bitCast(@as(@Vector(8, u16), @intCast(values))));
        var fours: [2]u64 = undefined;
        for (halves, &fours) |half, *four| {
            const pairs = (half & 0x0000ffff0000ffff) | (half & 0xffff0000ffff0000) >> (16 - width);
            four.* = (pairs & 0x00000000ffffffff) | (pairs & 0xffffffff00000000) >> (32 - 2 * width);
        }
        return @as(u128, fours[0]) | @as(u128, fours[1]) << @as(u7, 4) * width;
    }
    const quarters: [4]u64 = @as(@Vector(4, u64), @bitCast(@as(@Vector(8, u32), @intCast(values))));
    var pairs: [4]u64 = undefined;
    for (quarters, &pairs) |quarter, *pair| pair.* = (quarter & 0x00000000ffffffff) | (quarter & 0xffffffff00000000) >> (32 - width);
    var word: Packed = 0;
    for (pairs, 0..) |pair, k| word |= @as(Packed, pair) << @intCast(k * 2 * width);
    return word;
}

fn readUleb32(bytes: []const u8, pos: *usize) Error!u32 {
    var result: u32 = 0;
    for (0..5) |i| {
        if (pos.* >= bytes.len) return error.CorruptPage;
        const byte = bytes[pos.*];
        pos.* += 1;
        if (i == 4 and byte > 0x0f) return error.CorruptPage;
        result |= @as(u32, byte & 0x7f) << @intCast(i * 7);
        if (byte & 0x80 == 0) return result;
    }
    return error.CorruptPage;
}

// --- Plain byte arrays ---

const ByteArrayError = error{ CorruptPage, OutOfMemory };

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

const Decoded = struct { values: usize, bytes: usize };

pub fn decodeByteArrays(
    allocator: std.mem.Allocator,
    src: []const u8,
    ends: []u32,
    bytes: *std.ArrayList(u8),
    cut: bool,
) ByteArrayError!Decoded {
    var total: usize = 0;
    var scan: usize = 0;
    var longest: u32 = 0;
    const whole = for (ends, 0..) |_, i| {
        if (src.len - scan < 4) break i;
        const len = std.mem.readInt(u32, src[scan..][0..4], .little);
        if (len > src.len - scan - 4) break i;
        total += len;
        longest = @max(longest, len);
        scan += 4 + @as(usize, len);
    } else ends.len;
    if (whole < ends.len and !cut) return error.CorruptPage;
    const start = bytes.items.len;
    if (total > std.math.maxInt(u32) - start) return error.CorruptPage;
    const spare: usize = if (longest <= widest_window) widest_window else 0;
    try bytes.ensureUnusedCapacity(allocator, total + spare);
    const region = bytes.addManyAsSliceAssumeCapacity(total + spare);
    defer bytes.shrinkRetainingCapacity(start + total);
    var pos: usize = 0;
    const done = inline for (.{ 8, 16, 32, 64, widest_window }) |window| {
        if (longest <= window) break copyWindows(window, region, src, &pos, ends[0..whole], start);
    } else 0;
    var written: usize = if (done > 0) ends[done - 1] - start else 0;
    for (ends[done..whole]) |*end| {
        const len = std.mem.readInt(u32, src[pos..][0..4], .little);
        pos += 4;
        copyBytes(region[written..][0..len], src[pos..][0..len]);
        pos += len;
        written += len;
        end.* = @intCast(start + written);
    }
    return .{ .values = whole, .bytes = pos };
}

const widest_window = 128;

fn copyWindows(comptime window: usize, region: []u8, src: []const u8, pos: *usize, ends: []u32, start: usize) usize {
    var from = pos.*;
    defer pos.* = from;
    var written: usize = 0;
    for (ends, 0..) |*end, i| {
        if (src.len - from < 4 + window) return i;
        const len = std.mem.readInt(u32, src[from..][0..4], .little);
        region[written..][0..window].* = src[from + 4 ..][0..window].*;
        from += 4 + @as(usize, len);
        written += len;
        end.* = @intCast(start + written);
    }
    return ends.len;
}

// --- Dictionaries ---

pub const index_block = 1024;

const Span = struct { from: u32, len: u32 };

pub const copy_window = 32;

fn gatherWindows(comptime window: usize, region: []u8, dictionary_bytes: []const u8, spans: []const Span, ends: []u32, start: usize) void {
    var written: usize = 0;
    for (spans, ends) |span, *end| {
        region[written..][0..window].* = dictionary_bytes[span.from..][0..window].*;
        written += span.len;
        end.* = @intCast(start + written);
    }
}

pub fn gatherByteArrays(
    allocator: std.mem.Allocator,
    dictionary_ends: []const u32,
    dictionary_bytes: []const u8,
    decoder: *RleDecoder,
    ends: []u32,
    bytes: *std.ArrayList(u8),
) ByteArrayError!void {
    var indices: [index_block]u32 = undefined;
    var spans: [index_block]Span = undefined;
    var done: usize = 0;
    while (done < ends.len) {
        const n = @min(index_block, ends.len - done);
        const block = indices[0..n];
        try decoder.decode(u32, block);
        if (bits.largest(u32, block) >= dictionary_ends.len) return error.CorruptPage;
        var total: usize = 0;
        var longest: u32 = 0;
        var last_from: u32 = 0;
        const last_end = dictionary_ends.len - 1;
        for (block, spans[0..n]) |index, *span| {
            const from = dictionary_ends[@min(index -% 1, last_end)] * @intFromBool(index != 0);
            span.* = .{ .from = from, .len = dictionary_ends[index] - from };
            total += span.len;
            longest = @max(longest, span.len);
            last_from = @max(last_from, from);
        }
        const start = bytes.items.len;
        if (total > std.math.maxInt(u32) - start) return error.CorruptPage;
        if (longest <= copy_window and @as(usize, last_from) + copy_window <= dictionary_bytes.len) {
            try bytes.ensureUnusedCapacity(allocator, total + copy_window);
            const region = bytes.addManyAsSliceAssumeCapacity(total + copy_window);
            inline for (.{ 8, 16, copy_window }) |window| {
                if (longest <= window) break gatherWindows(window, region, dictionary_bytes, spans[0..n], ends[done..][0..n], start);
            }
            bytes.shrinkRetainingCapacity(start + total);
        } else {
            try bytes.ensureUnusedCapacity(allocator, total);
            const region = bytes.addManyAsSliceAssumeCapacity(total);
            var written: usize = 0;
            for (spans[0..n], ends[done..][0..n]) |span, *end| {
                copyBytes(region[written..][0..span.len], dictionary_bytes[span.from..][0..span.len]);
                written += span.len;
                end.* = @intCast(start + written);
            }
        }
        done += n;
    }
}

pub const DictionaryTrial = struct {
    values: usize,
    new: [2]usize,
    plain: usize,
    indices: usize,
    added: usize,

    pub fn share(trial: DictionaryTrial, ahead: usize, first: bool) f64 {
        const pages = real(ahead) / real(trial.values);
        const by_half = if (trial.new[1] >= trial.new[0]) 1 else real(trial.new[1]) / real(trial.new[0]);
        const factor = by_half * by_half;
        const sum = if (factor == 1) pages else factor * (1 - std.math.pow(f64, factor, pages)) / (1 - factor);
        const new = trial.new[0] + trial.new[1];
        const added = if (new == 0) 0 else real(trial.added) * 2 * real(trial.new[1]) / real(new) * sum;
        const counted = pages + @as(f64, if (first) 1 else 0);
        const with = counted * real(trial.indices) + added + if (first) real(trial.added) else 0;
        return with / @max(1, counted * real(trial.plain));
    }

    fn real(count: usize) f64 {
        return @floatFromInt(count);
    }
};

const DictionaryError = std.mem.Allocator.Error || error{PageTooLarge};

pub const DictionaryBuilder = struct {
    plain: std.ArrayList(u8) = .empty,
    entries: std.ArrayList(Entry) = .empty,
    count: usize = 0,
    slots: []u32 = &.{},
    table: []u32 = &.{},
    page: u32 = 1,
    earlier: struct { count: usize = 0, bytes: usize = 0 } = .{},
    byte_array: bool = true,
    width: usize = 0,

    pub const block = 32;
    pub const short_width = 8;

    const Entry = struct { key: u128, len: u32, start: u32, page: u32 };

    pub const Found = struct {
        index: u32,
        on_page: bool,
    };

    pub fn deinit(b: *DictionaryBuilder, allocator: std.mem.Allocator) void {
        b.plain.deinit(allocator);
        b.entries.deinit(allocator);
        allocator.free(b.table);
        b.* = undefined;
    }

    pub fn reset(b: *DictionaryBuilder, byte_array: bool, width: usize) void {
        b.plain.clearRetainingCapacity();
        b.entries.clearRetainingCapacity();
        b.count = 0;
        b.slots = b.table[0..0];
        b.page = 1;
        b.earlier = .{};
        b.byte_array = byte_array;
        b.width = width;
    }

    pub fn isShort(b: *const DictionaryBuilder) bool {
        return !b.byte_array and b.width <= short_width;
    }

    pub fn newPage(b: *DictionaryBuilder) void {
        b.earlier = .{ .count = b.count, .bytes = b.plain.items.len };
        b.page +%= 1;
        if (b.page != 0) return;
        for (b.entries.items) |*entry| entry.page = 0;
        b.page = 1;
    }

    pub fn heldBytes(b: *const DictionaryBuilder) usize {
        return b.plain.capacity + b.entries.capacity * @sizeOf(Entry) + b.table.len * @sizeOf(u32);
    }

    pub fn plainOf(b: *const DictionaryBuilder, index: u32) []const u8 {
        const entry = b.entries.items[index];
        return b.plain.items[entry.start - 4 ..][0 .. 4 + entry.len];
    }

    pub fn addShort(b: *DictionaryBuilder, allocator: std.mem.Allocator, values: []const u8, indices: []u32) DictionaryError!void {
        std.debug.assert(b.isShort() and b.width > 0 and values.len == indices.len * b.width);
        return switch (b.width) {
            4 => b.addWords(u32, true, allocator, values, indices),
            8 => b.addWords(u64, true, allocator, values, indices),
            1...3 => b.addWords(u32, false, allocator, values, indices),
            else => b.addWords(u64, false, allocator, values, indices),
        };
    }

    fn addWords(b: *DictionaryBuilder, comptime Word: type, comptime fills: bool, allocator: std.mem.Allocator, values: []const u8, indices: []u32) DictionaryError!void {
        const width = if (fills) @sizeOf(Word) else b.width;
        var at: usize = 0;
        while (at < indices.len) {
            const found = indices[at..@min(at + block, indices.len)];
            try b.reserve(allocator, found.len);
            try b.plain.ensureUnusedCapacity(allocator, found.len * width + @sizeOf(Word));
            const stored = b.plain.allocatedSlice();
            const table: Table = .of(b.slots);
            var hashes: [block]u64 = undefined;
            const alike = fills and found.len == block and isOneWord(Word, values[at * width ..][0 .. block * @sizeOf(Word)]);
            const looked_up = found[0..if (alike) 1 else found.len];
            for (hashes[0..looked_up.len], at..) |*hash, i| hash.* = hashOfWord(loadWord(Word, fills, values, i * width, width));
            if (table.isFar()) {
                for (hashes[0..looked_up.len]) |hash| @prefetch(&table.slots[table.first(hash)], .{});
                for (hashes[0..looked_up.len]) |hash| @prefetch(stored.ptr + ((table.slots[table.first(hash)] & table.low) -| 1) * width, .{});
            }
            for (hashes[0..looked_up.len], looked_up, at..) |hash, *result, i| {
                const word = loadWord(Word, fills, values, i * width, width);
                const tag = table.tag(hash);
                var slot = table.first(hash);
                while (true) : (slot = table.next(slot)) {
                    const held = table.slots[slot];
                    const entry = held ^ tag;
                    if (entry <= table.low and entry != 0) {
                        if (wordAt(Word, stored, entry - 1, width) == word) {
                            result.* = entry - 1;
                            break;
                        }
                    } else if (held == 0) {
                        std.mem.writeInt(Word, stored[b.plain.items.len..][0..@sizeOf(Word)], word, .little);
                        b.plain.items.len += width;
                        b.count += 1;
                        table.slots[slot] = tag | @as(u32, @intCast(b.count));
                        result.* = @intCast(b.count - 1);
                        break;
                    }
                }
            }
            if (alike) found[0..block].* = @splat(found[0]);
            at += found.len;
        }
    }

    fn isOneWord(comptime Word: type, raw: *const [block * @sizeOf(Word)]u8) bool {
        const words = bits.loadAs(@Vector(block, Word), raw);
        return @reduce(.And, words == @as(@Vector(block, Word), @splat(words[0])));
    }

    inline fn loadWord(comptime Word: type, comptime fills: bool, values: []const u8, at: usize, width: usize) Word {
        return if (fills) std.mem.readInt(Word, values[at..][0..@sizeOf(Word)], .little) else @truncate(bits.loadBytes(values, at, width));
    }

    fn wordAt(comptime Word: type, stored: []const u8, number: usize, width: usize) Word {
        const unused: std.math.Log2Int(Word) = @intCast(8 * (@sizeOf(Word) - width));
        return std.mem.readInt(Word, stored[number * width ..][0..@sizeOf(Word)], .little) << unused >> unused;
    }

    pub fn find(b: *DictionaryBuilder, allocator: std.mem.Allocator, values: []const []const u8, found: []Found) DictionaryError!void {
        std.debug.assert(!b.isShort() and values.len <= block and values.len == found.len);
        if (values.len == 0) return;
        try b.reserve(allocator, values.len);
        try b.entries.ensureUnusedCapacity(allocator, values.len);
        const table: Table = .of(b.slots);
        var keys: [block]u128 = undefined;
        var hashes: [block]u64 = undefined;
        for (values, keys[0..values.len], hashes[0..values.len]) |value, *key, *hash| {
            std.debug.assert(b.byte_array or value.len == b.width);
            if (value.len > std.math.maxInt(i32)) return error.PageTooLarge;
            key.* = keyOf(value);
            hash.* = hashOfKey(key.*, value.len);
            if (table.isFar()) @prefetch(&table.slots[table.first(hash.*)], .{});
        }
        const alike = values[0].len <= bits.short_key_width and for (values[1..], keys[1..values.len]) |value, key| {
            if (key != keys[0] or value.len != values[0].len) break false;
        } else true;
        const looked_up = if (alike) 1 else values.len;
        for (values[0..looked_up], keys[0..looked_up], hashes[0..looked_up], found[0..looked_up]) |value, key, hash, *result| {
            const tag = table.tag(hash);
            var slot = table.first(hash);
            while (true) : (slot = table.next(slot)) {
                const held = table.slots[slot];
                const number = held ^ tag;
                if (number <= table.low and number != 0) {
                    const entry = &b.entries.items[number - 1];
                    if (entry.key != key or entry.len != value.len or (value.len > bits.short_key_width and !std.mem.eql(u8, b.plain.items[entry.start..][0..value.len], value))) continue;
                    result.* = .{ .index = number - 1, .on_page = entry.page == b.page };
                    entry.page = b.page;
                    break;
                }
                if (held != 0) continue;
                const start = try b.append(allocator, value);
                b.entries.appendAssumeCapacity(.{ .key = key, .len = @intCast(value.len), .start = start, .page = b.page });
                b.count += 1;
                table.slots[slot] = tag | @as(u32, @intCast(b.count));
                result.* = .{ .index = @intCast(b.count - 1), .on_page = false };
                break;
            }
        }
        if (alike) @memset(found[1..], .{ .index = found[0].index, .on_page = true });
    }

    fn append(b: *DictionaryBuilder, allocator: std.mem.Allocator, value: []const u8) DictionaryError!u32 {
        const prefix: usize = if (b.byte_array) 4 else 0;
        const start = std.math.cast(u32, b.plain.items.len + prefix) orelse return error.PageTooLarge;
        try b.plain.ensureUnusedCapacity(allocator, prefix + value.len);
        const dst = b.plain.addManyAsSliceAssumeCapacity(prefix + value.len);
        if (b.byte_array) std.mem.writeInt(u32, dst[0..4], @intCast(value.len), .little);
        copyBytes(dst[prefix..], value);
        return start;
    }

    fn keyOf(value: []const u8) u128 {
        return if (value.len <= bits.short_key_width) bits.shortKey(value) else std.hash.Wyhash.hash(0, value);
    }

    fn hashOfKey(key: u128, length: usize) u64 {
        const high = @as(u64, @truncate(key >> 64)) ^ 0xa0761d6478bd642f;
        const low = @as(u64, @truncate(key)) ^ 0xe7037ed1a0b428db ^ length;
        const product = @as(u128, high) * low;
        return @as(u64, @truncate(product)) ^ @as(u64, @truncate(product >> 64));
    }

    fn hashOfWord(word: u64) u64 {
        return (word ^ word >> 32) *% 0x9e3779b97f4a7c15;
    }

    const Table = struct {
        slots: []u32,
        low: u32,
        shift: u6,

        inline fn of(slots: []u32) Table {
            return .{ .slots = slots, .low = @intCast(slots.len - 1), .shift = @intCast(64 - @as(u7, @ctz(slots.len))) };
        }

        inline fn first(table: Table, hash: u64) usize {
            return @intCast(hash >> table.shift);
        }

        inline fn next(table: Table, slot: usize) usize {
            return (slot + 1) & (table.slots.len - 1);
        }

        inline fn tag(table: Table, hash: u64) u32 {
            return @as(u32, @truncate(hash >> 8)) & ~table.low;
        }

        inline fn isFar(table: Table) bool {
            return table.slots.len * @sizeOf(u32) >= 64 * 1024;
        }
    };

    fn holds(slots: usize, count: usize) bool {
        return count <= slots / 2 or (slots >= 1 << 16 and count <= slots / 8 * 5);
    }

    fn reserve(b: *DictionaryBuilder, allocator: std.mem.Allocator, more: usize) DictionaryError!void {
        const count = b.count + more;
        if (holds(b.slots.len, count)) return;
        if (count > std.math.maxInt(i32) / 2) return error.PageTooLarge;
        var size = @max(256, std.math.ceilPowerOfTwoAssert(usize, count));
        while (!holds(size, count)) size *= 2;
        if (b.table.len < size) b.table = allocator.remap(b.table, size) orelse blk: {
            allocator.free(b.table);
            b.table = &.{};
            b.slots = &.{};
            break :blk try allocator.alloc(u32, size);
        };
        b.slots = b.table[0..size];
        bits.fillBytes(std.mem.sliceAsBytes(b.slots), 0);
        const table: Table = .of(b.slots);
        if (b.isShort()) {
            for (0..b.count) |i| place(table, hashOfWord(bits.loadBytes(b.plain.items, i * b.width, b.width)), i + 1);
        } else for (b.entries.items, 1..) |entry, number| place(table, hashOfKey(entry.key, entry.len), number);
    }

    fn place(table: Table, hash: u64, number: usize) void {
        var slot = table.first(hash);
        while (table.slots[slot] != 0) slot = table.next(slot);
        table.slots[slot] = table.tag(hash) | @as(u32, @intCast(number));
    }
};

pub fn encodeIndices(out: *std.Io.Writer, indices: []const u32, entries: usize) std.Io.Writer.Error!void {
    std.debug.assert(entries > 0);
    const width = bitWidth(entries - 1);
    try out.writeByte(width);
    try encodeHybrid(u32, out, indices, width);
}

// --- Delta encodings ---

pub const DeltaDecoder = struct {
    src: []const u8,
    pos: usize = 0,
    started: bool = false,
    count: usize = 0,
    decoded: usize = 0,
    minis: usize = 0,
    per_mini: usize = 0,
    first: i64 = 0,
    previous: u64 = 0,
    min_delta: i64 = 0,
    widths: []const u8 = &.{},
    mini_index: usize = 0,
    mini_pos: usize = 0,
    mini_width: u8 = 0,
    mini_len: usize = 0,
    mini_done: usize = 0,
    mini_delta: u64 = 0,
    mini_exact: bool = false,

    fn start(d: *DeltaDecoder) Error!void {
        if (d.started) return;
        var reader: thrift.Reader = .{ .bytes = d.src };
        const block = reader.readVarint() catch return error.CorruptPage;
        const minis = reader.readVarint() catch return error.CorruptPage;
        const count = reader.readVarint() catch return error.CorruptPage;
        if (block == 0 or block > std.math.maxInt(u32) or block % 128 != 0 or minis == 0 or minis > block or block % minis != 0 or (block / minis) % 32 != 0) return error.CorruptPage;
        d.first = reader.readInt(i64) catch return error.CorruptPage;
        d.count = std.math.cast(usize, count) orelse return error.CorruptPage;
        d.minis = std.math.cast(usize, minis) orelse return error.CorruptPage;
        d.per_mini = std.math.cast(usize, block / minis) orelse return error.CorruptPage;
        d.pos = reader.pos;
        d.mini_index = d.minis;
        d.started = true;
    }

    pub fn next(d: *DeltaDecoder, comptime T: type, out: []T) Error!void {
        if (out.len == 0) return;
        try d.start();
        if (out.len > d.count - d.decoded) return error.CorruptPage;
        var filled: usize = 0;
        if (d.decoded == 0) {
            out[0] = try valueOf(T, d.first);
            d.previous = @bitCast(d.first);
            filled = 1;
            d.decoded = 1;
        }
        while (filled < out.len) {
            if (d.mini_done == d.mini_len) try d.nextMini(T);
            const take = @min(d.mini_len - d.mini_done, out.len - filled);
            const values = out[filled..][0..take];
            if (T == i32 and d.mini_exact) try d.addUpExactly(values) else d.addUp(T, values);
            d.mini_done += take;
            filled += take;
            d.decoded += take;
        }
    }

    fn valueOf(comptime T: type, sum: i64) Error!T {
        if (std.math.cast(T, sum)) |value| return value;
        if (T == i32) if (std.math.cast(u32, sum)) |value| return @bitCast(value);
        return error.CorruptPage;
    }

    fn addUpExactly(d: *DeltaDecoder, out: []i32) Error!void {
        const src = d.src[d.mini_pos..];
        const width: usize = d.mini_width;
        const mask = if (width == 0) 0 else @as(u64, std.math.maxInt(u64)) >> @intCast(64 - width);
        for (out, d.mini_done..) |*slot, i| {
            d.previous +%= d.mini_delta +% if (width == 0) 0 else bits.load64(src, i * width) & mask;
            slot.* = try valueOf(i32, @bitCast(d.previous));
        }
    }

    fn addUp(d: *DeltaDecoder, comptime T: type, out: []T) void {
        const U = @Int(.unsigned, @bitSizeOf(T));
        var value = d.previous;
        defer d.previous = value;
        const width: usize = d.mini_width;
        if (width == 0) {
            for (out) |*slot| {
                value +%= d.mini_delta;
                slot.* = @bitCast(@as(U, @truncate(value)));
            }
            return;
        }
        const src = d.src[d.mini_pos..];
        const mask = @as(u64, std.math.maxInt(u64)) >> @intCast(64 - width);
        var bit = d.mini_done * width;
        var direct: usize = 0;
        if (width <= 57 and src.len >= 8 and bit / 8 <= src.len - 8) {
            direct = @min(out.len, ((src.len - 8) * 8 + 7 - bit) / width + 1);
            for (out[0..direct]) |*slot| {
                value +%= d.mini_delta +% (std.mem.readInt(u64, src[bit / 8 ..][0..8], .little) >> @intCast(bit % 8) & mask);
                slot.* = @bitCast(@as(U, @truncate(value)));
                bit += width;
            }
        }
        for (out[direct..]) |*slot| {
            value +%= d.mini_delta +% (bits.load64(src, bit) & mask);
            slot.* = @bitCast(@as(U, @truncate(value)));
            bit += width;
        }
    }

    pub fn skipAll(d: *DeltaDecoder, comptime T: type) Error!usize {
        if (d.src.len == 0) return 0;
        try d.start();
        _ = try valueOf(T, d.first);
        if (d.decoded == 0 and d.count > 0) d.decoded = 1;
        while (d.decoded < d.count) {
            if (d.mini_done == d.mini_len) try d.nextMini(T);
            const take = @min(d.mini_len - d.mini_done, d.count - d.decoded);
            d.mini_done += take;
            d.decoded += take;
        }
        return d.pos;
    }

    pub fn finish(d: *DeltaDecoder) Error!void {
        if (d.src.len == 0) return;
        try d.start();
        if (d.decoded != d.count) return error.CorruptPage;
    }

    fn nextMini(d: *DeltaDecoder, comptime T: type) Error!void {
        const remaining = d.count - d.decoded;
        if (d.mini_index == d.minis) {
            var reader: thrift.Reader = .{ .bytes = d.src, .pos = d.pos };
            d.min_delta = reader.readInt(i64) catch return error.CorruptPage;
            if (d.minis > reader.remaining()) return error.CorruptPage;
            d.widths = d.src[reader.pos..][0..d.minis];
            reader.pos += d.minis;
            d.pos = reader.pos;
            d.mini_index = 0;
        }
        const width = d.widths[d.mini_index];
        d.mini_index += 1;
        const Difference = if (T == i32) i33 else T;
        if (width > @bitSizeOf(Difference)) return error.CorruptPage;
        const length = (d.per_mini / 8) * width;
        if (length > d.src.len - d.pos) return error.CorruptPage;
        if (std.math.cast(Difference, d.min_delta) == null) return error.CorruptPage;
        d.mini_delta = @bitCast(d.min_delta);
        d.mini_exact = width > @bitSizeOf(T) or std.math.cast(T, d.min_delta) == null;
        d.mini_pos = d.pos;
        d.mini_width = width;
        d.pos += length;
        d.mini_len = @min(d.per_mini, remaining);
        d.mini_done = 0;
    }
};

const EncodeError = std.Io.Writer.Error || std.mem.Allocator.Error;

const block_values = 128;
const mini_values = 32;
const minis_per_block = block_values / mini_values;

pub fn encodeBinaryPacked(comptime T: type, out: *std.Io.Writer, values: []const T) std.Io.Writer.Error!void {
    comptime std.debug.assert(T == i32 or T == i64);
    const U = @Int(.unsigned, @bitSizeOf(T));
    try writeUleb(out, block_values);
    try writeUleb(out, minis_per_block);
    try writeUleb(out, values.len);
    try writeZigzag(out, if (values.len == 0) 0 else values[0]);
    if (values.len < 2) return;
    var deltas: [block_values]T = undefined;
    var residuals: [block_values]u64 = undefined;
    var index: usize = 1;
    while (index < values.len) {
        const count = @min(block_values, values.len - index);
        var least: T = std.math.maxInt(T);
        for (deltas[0..count], values[index..][0..count], values[index - 1 ..][0..count]) |*delta, value, before| {
            delta.* = value -% before;
            least = @min(least, delta.*);
        }
        try writeZigzag(out, least);
        for (residuals[0..count], deltas[0..count]) |*residual, delta| residual.* = @as(U, @bitCast(delta -% least));
        var widths: [minis_per_block]u8 = @splat(0);
        for (0..minis_per_block) |mini| {
            const from = mini * mini_values;
            if (from >= count) break;
            var high: u64 = 0;
            for (residuals[from..@min(from + mini_values, count)]) |residual| high |= residual;
            widths[mini] = bitWidth(high);
        }
        try out.writeAll(&widths);
        for (0..minis_per_block) |mini| {
            const from = mini * mini_values;
            if (from >= count) break;
            try packMini(out, residuals[from..@min(from + mini_values, count)], widths[mini]);
        }
        index += count;
    }
}

fn packMini(out: *std.Io.Writer, residuals: []const u64, width: u8) std.Io.Writer.Error!void {
    var bytes: [8 * (mini_values + 1)]u8 = @splat(0);
    var at: usize = 0;
    var word: u64 = 0;
    var held: u7 = 0;
    for (residuals) |value| {
        std.debug.assert(width == 64 or value >> @intCast(width) == 0);
        word |= value << @intCast(held);
        if (held + width < 64) {
            held += @intCast(width);
            continue;
        }
        std.mem.writeInt(u64, bytes[at..][0..8], word, .little);
        at += 8;
        word = if (held == 0) 0 else value >> @intCast(64 - held);
        held = @intCast(@as(usize, held) + width - 64);
    }
    std.mem.writeInt(u64, bytes[at..][0..8], word, .little);
    try out.writeAll(bytes[0 .. mini_values / 8 * @as(usize, width)]);
}

pub fn encodeLengthByteArray(allocator: std.mem.Allocator, out: *std.Io.Writer, plain: []const u8, count: usize) EncodeError!void {
    const lengths = try allocator.alloc(i32, count);
    defer allocator.free(lengths);
    var at: usize = 0;
    for (lengths) |*length| length.* = @intCast(valueAt(plain, &at, null).len);
    try encodeBinaryPacked(i32, out, lengths);
    at = 0;
    for (0..count) |_| {
        const value = valueAt(plain, &at, null);
        copyBytes(try out.writableSlice(value.len), value);
    }
}

pub fn encodeByteArray(allocator: std.mem.Allocator, out: *std.Io.Writer, plain: []const u8, count: usize, width: ?usize) EncodeError!void {
    const lengths = try allocator.alloc(i32, 2 * count);
    defer allocator.free(lengths);
    const prefixes = lengths[0..count];
    const suffixes = lengths[count..];
    var at: usize = 0;
    var previous: []const u8 = &.{};
    for (0..count) |i| {
        const value = valueAt(plain, &at, width);
        const shared = commonPrefix(previous, value);
        prefixes[i] = @intCast(shared);
        suffixes[i] = @intCast(value.len - shared);
        previous = value;
    }
    try encodeBinaryPacked(i32, out, prefixes);
    try encodeBinaryPacked(i32, out, suffixes);
    at = 0;
    for (prefixes) |prefix| {
        const suffix = valueAt(plain, &at, width)[@intCast(prefix)..];
        copyBytes(try out.writableSlice(suffix.len), suffix);
    }
}

fn valueAt(plain: []const u8, at: *usize, width: ?usize) []const u8 {
    if (width) |bytes| {
        defer at.* += bytes;
        return plain[at.*..][0..bytes];
    }
    const length = std.mem.readInt(u32, plain[at.*..][0..4], .little);
    defer at.* += 4 + length;
    return plain[at.* + 4 ..][0..length];
}

fn commonPrefix(a: []const u8, b: []const u8) usize {
    const limit = @min(a.len, b.len);
    var n: usize = 0;
    while (n + 8 <= limit) : (n += 8) {
        const unequal = std.mem.readInt(u64, a[n..][0..8], .little) ^ std.mem.readInt(u64, b[n..][0..8], .little);
        if (unequal != 0) return n + @ctz(unequal) / 8;
    }
    while (n < limit and a[n] == b[n]) n += 1;
    return n;
}

// --- ALP ---

const AlpError = error{ CorruptPage, UnsupportedEncoding };

pub const AlpDecoder = struct {
    vectors: []const u8 = &.{},
    pos: usize = 0,
    count: usize = 0,
    done: usize = 0,
    vector_values: usize = 1,

    const header_size = 7;

    pub fn init(body: []const u8) AlpError!AlpDecoder {
        if (body.len == 0) return .{};
        if (body.len < header_size) return error.CorruptPage;
        if (body[0] != 0 or body[1] != 0) return error.UnsupportedEncoding;
        if (body[2] < 3 or body[2] > 15) return error.CorruptPage;
        const vector_values = @as(usize, 1) << @intCast(body[2]);
        const count = std.math.cast(usize, std.mem.readInt(i32, body[3..7], .little)) orelse return error.CorruptPage;
        const vectors = body[header_size..];
        const offsets = 4 * (std.math.divCeil(usize, count, vector_values) catch unreachable);
        if (offsets > vectors.len) return error.CorruptPage;
        return .{ .vectors = vectors, .pos = offsets, .count = count, .vector_values = vector_values };
    }

    pub fn nextCount(d: *const AlpDecoder) usize {
        return @min(d.vector_values, d.count - d.done);
    }

    pub fn next(d: *AlpDecoder, comptime F: type, out: []F) Error!void {
        const U = @Int(.unsigned, @bitSizeOf(F));
        const size = @sizeOf(F);
        const head_size = 5 + size;
        std.debug.assert(out.len == d.nextCount() and out.len > 0);
        const offset = std.mem.readInt(u32, d.vectors[4 * (d.done / d.vector_values) ..][0..4], .little);
        if (offset != d.pos or d.vectors.len - d.pos < head_size) return error.CorruptPage;
        const head = d.vectors[d.pos..][0..head_size];
        const exponent = head[0];
        const factor = head[1];
        const exceptions: usize = std.mem.readInt(u16, head[2..4], .little);
        const base = std.mem.readInt(U, head[4..][0..size], .little);
        const width = head[4 + size];
        if (exponent >= tens(F).len or factor > exponent or width > @bitSizeOf(F) or exceptions > out.len) return error.CorruptPage;
        const packed_size = (out.len * width + 7) / 8;
        const body = d.vectors[d.pos + head_size ..];
        if (body.len < packed_size + exceptions * (2 + size)) return error.CorruptPage;
        unpackDecimals(F, out, body, width, base, tens(F)[factor], tenths(F)[exponent]);
        const places = body[packed_size..][0 .. 2 * exceptions];
        const values = body[packed_size + places.len ..][0 .. size * exceptions];
        for (0..exceptions) |i| {
            const place = std.mem.readInt(u16, places[2 * i ..][0..2], .little);
            if (place >= out.len) return error.CorruptPage;
            out[place] = @bitCast(std.mem.readInt(U, values[size * i ..][0..size], .little));
        }
        d.pos += head_size + packed_size + places.len + values.len;
        d.done += out.len;
    }

    pub fn finish(d: *const AlpDecoder) Error!void {
        if (d.done != d.count or d.pos != d.vectors.len) return error.CorruptPage;
    }
};

fn tens(comptime F: type) []const F {
    return if (F == f32) &.{ 1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10 } else &.{ 1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18 };
}

fn tenths(comptime F: type) []const F {
    return if (F == f32) &.{ 1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10 } else &.{ 1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18 };
}

fn unpackDecimals(comptime F: type, out: []F, src: []const u8, width: usize, base: @Int(.unsigned, @bitSizeOf(F)), up: F, down: F) void {
    const U = @TypeOf(base);
    const block = 64;
    const lanes = 8;
    const Integers = @Vector(lanes, U);
    const Floats = @Vector(lanes, F);
    const mask: U = if (width == 0) 0 else @as(U, std.math.maxInt(U)) >> @intCast(@bitSizeOf(U) - width);
    const magic: f64 = 0x1.8p52;
    const is_small = if (F == f64) base +% (1 << 51) < 1 << 52 and base +% mask +% (1 << 51) < 1 << 52 and mask < 1 << 52 else false;
    var decoder: RleDecoder = .{ .bytes = src, .bit_width = @intCast(@min(width, max_bit_width)) };
    var narrow: [block]u32 = @splat(0);
    var differences: [block]U = @splat(0);
    var i: usize = 0;
    while (i < out.len) : (i += block) {
        const values = out[i..][0..@min(block, out.len - i)];
        if (width <= max_bit_width) {
            decoder.readPackedRun(u32, narrow[0..values.len]);
        } else for (differences[0..values.len], i..) |*difference, k| difference.* = @truncate(bits.load64(src, k * width) & mask);
        var j: usize = 0;
        while (j < values.len) : (j += lanes) {
            const offsets: Integers = if (width <= max_bit_width) @as(@Vector(lanes, u32), narrow[j..][0..lanes].*) else differences[j..][0..lanes].*;
            const integers = offsets +% @as(Integers, @splat(base));
            const floats: Floats = if (F == f64 and is_small)
                @as(Floats, @bitCast(integers +% @as(Integers, @splat(@bitCast(magic))))) - @as(Floats, @splat(magic))
            else
                @floatFromInt(@as(@Vector(lanes, @Int(.signed, @bitSizeOf(F))), @bitCast(integers)));
            const scaled: [lanes]F = floats * @as(Floats, @splat(up)) * @as(Floats, @splat(down));
            const count = @min(lanes, values.len - j);
            if (count == lanes) values[j..][0..lanes].* = scaled else @memcpy(values[j..], scaled[0..count]);
        }
    }
}

// --- Byte stream split ---

pub fn encodeByteStreamSplit(allocator: std.mem.Allocator, out: *std.Io.Writer, plain: []const u8, width: usize) EncodeError!void {
    std.debug.assert(width > 0 and plain.len % width == 0);
    const count = plain.len / width;
    const streams = try allocator.alloc(u8, plain.len);
    defer allocator.free(streams);
    for (0..width) |lane| {
        for (0..count) |i| streams[lane * count + i] = plain[i * width + lane];
    }
    try out.writeAll(streams);
}

// --- Tests ---

test "[property] - [rle encoder]: a run of one value encodes as encodeHybrid encodes equal values" {
    for ([_]u8{ 1, 2, 3, 9 }) |bit_width| {
        for (0..40) |count| {
            var expected_buffer: [256]u8 = undefined;
            var expected = std.Io.Writer.fixed(&expected_buffer);
            var values: [40]u16 = undefined;
            @memset(values[0..count], 1);
            try encodeHybrid(u16, &expected, values[0..count], bit_width);
            var actual_buffer: [256]u8 = undefined;
            var actual = std.Io.Writer.fixed(&actual_buffer);
            try encodeHybridRun(&actual, 1, count, bit_width);
            try std.testing.expectEqualSlices(u8, expected.buffered(), actual.buffered());
        }
    }
}

test "[unit] - [rle encoder]: booleans round-trip behind a length prefix" {
    const plain = [_]u8{ 0b1010_0110, 0b0000_0001 };
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    try encodeBooleans(std.testing.allocator, &out, &plain, 9);
    const written = out.written();
    try std.testing.expectEqual(@as(u32, @intCast(written.len - 4)), std.mem.readInt(u32, written[0..4], .little));
    var decoder = try RleDecoder.init(written[4..], 1);
    var values: [9]u8 = undefined;
    try decoder.decode(u8, &values);
    try std.testing.expectEqualSlices(u8, &.{ 0, 1, 1, 0, 0, 1, 0, 1, 1 }, &values);
}

fn repeats(values: []const u32, from: usize, length: usize) bool {
    return from + length <= values.len and std.mem.allEqual(u32, values[from..][0..length], values[from]);
}

fn hybridByBits(out: []u8, values: []const u32, bit_width: u8) usize {
    const width: usize = bit_width;
    const enough = minRleRun(bit_width);
    var at: usize = 0;
    var i: usize = 0;
    while (i < values.len) {
        var end = i;
        const packs = !repeats(values, i, enough);
        if (packs) {
            while (end == i or (end < values.len and !repeats(values, end, enough))) end = @min(end + 8, values.len);
        } else while (end < values.len and values[end] == values[i]) : (end += 1) {}
        const groups = (end - i + 7) / 8;
        var header = if (packs) groups << 1 | 1 else (end - i) << 1;
        while (header > 0x7f) : (header >>= 7) {
            out[at] = @as(u8, @truncate(header)) | 0x80;
            at += 1;
        }
        out[at] = @intCast(header);
        at += 1;
        const body = out[at..][0..if (packs) groups * width else (width + 7) / 8];
        @memset(body, 0);
        for (if (packs) values[i..end] else values[i..][0..1], 0..) |value, k| for (0..width) |bit| {
            const place = k * width + bit;
            body[place / 8] |= @as(u8, @intCast(value >> @intCast(bit) & 1)) << @intCast(place % 8);
        };
        at += body.len;
        i = end;
    }
    return at;
}

test "[property] - [rle encoder]: runs and packed groups follow their definition bit by bit" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    inline for (.{ u8, u16, u32 }) |T| for (0..70) |round| {
        const width: u8 = @intCast(round % @min(33, @bitSizeOf(T) + 1));
        const largest: u32 = @truncate((@as(u64, 1) << @intCast(width)) - 1);
        var values: [420]u32 = undefined;
        var narrow: [values.len]T = undefined;
        const count = random.uintAtMost(usize, values.len);
        var i: usize = 0;
        while (i < count) {
            const length = @min(count - i, 1 + random.uintAtMost(usize, if (random.uintLessThan(u8, 4) == 0) 150 else 26));
            const one = random.uintAtMost(u32, largest);
            const other = if (random.boolean()) one else random.uintAtMost(u32, largest);
            for (values[i..][0..length]) |*value| value.* = if (random.boolean()) one else other;
            i += length;
        }
        for (narrow[0..count], values[0..count]) |*value, wide| value.* = @intCast(wide);
        var expected: [4096]u8 = undefined;
        const length = hybridByBits(&expected, values[0..count], width);
        for ([_]usize{ length, 4096 }) |room| {
            var buffer: [4096]u8 = undefined;
            var out = std.Io.Writer.fixed(buffer[0..room]);
            try encodeHybrid(T, &out, narrow[0..count], width);
            try std.testing.expectEqualSlices(u8, expected[0..length], out.buffered());
        }
    };
}

test "[property] - [rle encoder]: encoded values decode back at every width and run shape" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var out_buffer: [4096]u8 = undefined;
    var values: [700]u32 = undefined;
    for (0..40) |round| {
        const width: u8 = @intCast(1 + round % 32);
        const limit: u64 = @as(u64, 1) << @intCast(width);
        for (&values, 0..) |*value, i| {
            value.* = if ((i / 37) % 2 == 0) @intCast((i / 37) % limit) else @intCast(random.uintLessThan(u64, limit));
        }
        var out = std.Io.Writer.fixed(&out_buffer);
        try encodeHybrid(u32, &out, &values, width);
        var decoder = try RleDecoder.init(out.buffered(), width);
        var decoded: [700]u32 = undefined;
        try decoder.decode(u32, &decoded);
        try std.testing.expectEqualSlices(u32, &values, &decoded);
    }
}

test "[unit] - [rle hybrid]: decodes the spec's bit-packed example and RLE runs" {
    var d = try RleDecoder.init(&.{ 0x03, 0x88, 0xc6, 0xfa }, 3);
    var out: [8]u32 = undefined;
    try d.decode(u32, &out);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 2, 3, 4, 5, 6, 7 }, &out);

    var mixed = try RleDecoder.init(&.{ 0x0a, 0x02, 0x01, 0x03, 0x01, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00 }, 9);
    var levels: [8]u16 = undefined;
    try mixed.decode(u16, &levels);
    try std.testing.expectEqualSlices(u16, &.{ 0x102, 0x102, 0x102, 0x102, 0x102, 1, 2, 0 }, &levels);
}

test "[unit] - [rle hybrid]: takeRepeated stops at the run and at bit-packed values" {
    var d = try RleDecoder.init(&.{ 0x0a, 0x02, 0x03, 0x24, 0x49 }, 2);
    try std.testing.expect((try d.takeRepeated(0)) == null);
    const first = (try d.takeRepeated(3)).?;
    try std.testing.expectEqual(@as(u32, 2), first.value);
    try std.testing.expectEqual(@as(usize, 3), first.count);
    const rest = (try d.takeRepeated(10)).?;
    try std.testing.expectEqual(@as(usize, 2), rest.count);
    try std.testing.expect((try d.takeRepeated(10)) == null);
    var out: [8]u32 = undefined;
    try d.decode(u32, &out);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 2, 0, 1, 2, 0, 1 }, &out);
}

test "[edge] - [rle hybrid]: bit width 0 decodes zeros from both run kinds" {
    var d = try RleDecoder.init(&.{ 0x08, 0x03 }, 0);
    var out: [12]u32 = undefined;
    try d.decode(u32, &out);
    try std.testing.expectEqualSlices(u32, &@as([12]u32, @splat(0)), &out);
}

test "[failure] - [rle hybrid]: rejects data that ends before the requested count" {
    var d = try RleDecoder.init(&.{ 0x03, 0x88 }, 3);
    var out: [8]u32 = undefined;
    try std.testing.expectError(error.CorruptPage, d.decode(u32, &out));
    var short_rle = try RleDecoder.init(&.{ 0x04, 0x01 }, 9);
    try std.testing.expectError(error.CorruptPage, short_rle.decode(u32, out[0..1]));
    try std.testing.expectError(error.CorruptPage, RleDecoder.init(&.{}, 33));
    var no_header = try RleDecoder.init(&.{}, 1);
    try std.testing.expectError(error.CorruptPage, no_header.decode(u32, out[0..1]));
}

test "[failure] - [rle hybrid]: a run's value must fit the bit width" {
    for ([_]struct { width: u8, bytes: []const u8 }{ .{ .width = 1, .bytes = &.{ 16, 20 } }, .{ .width = 2, .bytes = &.{ 16, 4 } }, .{ .width = 12, .bytes = &.{ 16, 0, 0x10 } } }) |case| {
        var d = try RleDecoder.init(case.bytes, case.width);
        var out: [8]u32 = undefined;
        try std.testing.expectError(error.CorruptPage, d.decode(u32, &out));
        d = try RleDecoder.init(case.bytes, case.width);
        try std.testing.expectError(error.CorruptPage, d.takeRepeated(8));
    }
    var widest = try RleDecoder.init(&.{ 16, 0xff, 0xff, 0xff, 0xff }, 32);
    try std.testing.expectEqual(@as(u32, 0xffff_ffff), (try widest.takeRepeated(8)).?.value);
}

test "[failure] - [level runs]: runs must hold exactly the page's value count" {
    const runs = [_]u8{ 4, 1, 4, 0 };
    try checkCount(&runs, 1, 4);
    try std.testing.expectError(error.CorruptPage, checkCount(&runs, 1, 2));
    try std.testing.expectError(error.CorruptPage, checkCount(&runs, 1, 5));
}

test "[unit] - [level runs]: a bit-packed final group may pad past the count" {
    const group = [_]u8{ 3, 0x05 };
    try checkCount(&group, 1, 8);
    try checkCount(&group, 1, 6);
    try std.testing.expectError(error.CorruptPage, checkCount(&group, 1, 0));
    const short = [_]u8{ 21, 0x05 };
    try std.testing.expectError(error.CorruptPage, checkCount(&short, 1, 3));
    const cut = [_]u8{ 5, 0x01, 0x02, 0x03, 0x04 };
    try checkCount(&cut, 3, 10);
    try std.testing.expectError(error.CorruptPage, checkCount(&cut, 3, 11));
}

test "[regression] - [level runs]: a final bit-packed run may pad past the count by whole groups" {
    var run: [33]u8 = @splat(0);
    run[0] = 0x41;
    try checkCount(&run, 1, 8);
    try checkCount(&run, 1, 256);
    try std.testing.expectError(error.CorruptPage, checkCount(&run, 1, 0));
    try std.testing.expectError(error.CorruptPage, checkCount(run[0..10], 1, 8));
    var followed: [35]u8 = @splat(0);
    followed[0] = 0x41;
    followed[33] = 0x02;
    try std.testing.expectError(error.CorruptPage, checkCount(&followed, 1, 8));
}

test "[failure] - [rle hybrid]: a bit-packed run without a group is corrupt" {
    const bytes = [_]u8{ 0x01, 0x10, 0x01 };
    var out: [8]u8 = undefined;
    for ([_]usize{ 0, 1 }) |from| {
        var decoder = try RleDecoder.init(bytes[from..], 1);
        if (from == 0) {
            try std.testing.expectError(error.CorruptPage, checkCount(&bytes, 1, 8));
            try std.testing.expectError(error.CorruptPage, decoder.decode(u8, &out));
        } else {
            try checkCount(bytes[from..], 1, 8);
            try decoder.decode(u8, &out);
            try std.testing.expectEqual(@as([8]u8, @splat(1)), out);
        }
    }
}

test "[failure] - [rle hybrid]: a bit-packed run may lack bytes of its last group alone" {
    const bytes = [_]u8{ 0x07, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc, 0xfe, 0x10, 0x32 };
    var out: [20]u8 = undefined;
    var whole = try RleDecoder.init(&bytes, 4);
    try whole.decode(u8, &out);
    for (out, 0..) |value, i| try std.testing.expectEqual(@as(u8, @intCast(i % 16)), value);
    var two = try RleDecoder.init(bytes[0..9], 4);
    try two.decode(u8, out[0..16]);
    var cut = try RleDecoder.init(bytes[0..8], 4);
    try std.testing.expectError(error.CorruptPage, cut.decode(u8, out[0..1]));
}

test "[failure] - [level runs]: values after a zero run header are corrupt" {
    const bytes = [_]u8{ 0x00, 0x00, 0x03, 0x05 };
    try std.testing.expectError(error.CorruptPage, checkCount(&bytes, 1, 3));
    var decoder = try RleDecoder.init(&bytes, 1);
    var out: [3]u8 = undefined;
    try std.testing.expectError(error.CorruptPage, decoder.decode(u8, &out));
}

test "[edge] - [level runs]: zero bytes after the last value are padding" {
    const rle = [_]u8{ 0x10, 0x01, 0x00, 0x00, 0x00 };
    try checkCount(&rle, 1, 8);
    var rle_decoder = try RleDecoder.init(&rle, 1);
    var rle_out: [8]u8 = undefined;
    try rle_decoder.decode(u8, &rle_out);
    try std.testing.expectEqualSlices(u8, &@as([8]u8, @splat(1)), &rle_out);
    const group = [_]u8{ 0x03, 0x05, 0x00, 0x00 };
    try checkCount(&group, 1, 8);
    try checkCount(&group, 1, 3);
}

test "[property] - [rle hybrid]: decodeBitsFrom matches the value decoder" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var encoded: [64]u8 = undefined;
    var want: [200]u8 = undefined;
    var got: [32]u8 = undefined;
    for (0..500) |_| {
        var len: usize = 0;
        var values: usize = 0;
        while (len < 56 and values < 180) {
            if (random.boolean()) {
                const run = 1 + random.uintAtMost(u8, 19);
                encoded[len] = run << 1;
                encoded[len + 1] = @intFromBool(random.boolean());
                len += 2;
                values += run;
            } else {
                encoded[len] = 0x03;
                encoded[len + 1] = random.int(u8);
                len += 2;
                values += 8;
            }
        }
        var reference = try RleDecoder.init(encoded[0..len], 1);
        try reference.decode(u8, want[0..values]);
        const start = random.uintAtMost(usize, 7);
        const split = random.uintAtMost(usize, values);
        @memset(&got, 0);
        var decoder = try RleDecoder.init(encoded[0..len], 1);
        var ones = try decodeBitsFrom(&decoder, &got, start, split);
        ones += try decodeBitsFrom(&decoder, &got, start + split, values - split);
        var expected_ones: usize = 0;
        for (want[0..values], 0..) |value, i| {
            try std.testing.expectEqual(value == 1, (got[(start + i) / 8] >> @intCast((start + i) % 8)) & 1 == 1);
            expected_ones += value;
        }
        try std.testing.expectEqual(expected_ones, ones);
    }
}

test "[property] - [rle hybrid]: grouped unpacking matches one-at-a-time decoding" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var encoded: [1 + 40 * 32 + 16]u8 = undefined;
    var fast: [320]u32 = undefined;
    for (1..max_bit_width + 1) |width| {
        for (0..20) |_| {
            const groups = random.intRangeAtMost(usize, 1, 40);
            random.bytes(&encoded);
            encoded[0] = @intCast((groups << 1) | 1);
            const slack = random.uintAtMost(usize, 16);
            const input = encoded[0 .. 1 + groups * width + slack];
            const values = groups * 8;
            const split = random.uintAtMost(usize, values);
            var d = try RleDecoder.init(input, @intCast(width));
            try d.decode(u32, fast[0..split]);
            try d.decode(u32, fast[split..values]);
            for (0..values) |v| {
                var expected: u64 = 0;
                for (0..width) |b| {
                    const bit = v * width + b;
                    expected |= @as(u64, (input[1 + bit / 8] >> @intCast(bit % 8)) & 1) << @intCast(b);
                }
                try std.testing.expectEqual(@as(u32, @intCast(expected)), fast[v]);
            }
        }
    }
}

test "[unit] - [bit packed msb]: decodes the deprecated level encoding" {
    var out: [8]u8 = undefined;
    var decoder = try MsbDecoder.init(&.{ 0x05, 0x39, 0x77, 0xff }, 3);
    try decoder.decode(u8, &out);
    try std.testing.expectEqual(@as(usize, 24), decoder.bit_pos);
    try std.testing.expectEqualSlices(u8, &.{ 0, 1, 2, 3, 4, 5, 6, 7 }, &out);
    var short = try MsbDecoder.init(&.{ 0x05, 0x39 }, 3);
    try std.testing.expectError(error.CorruptPage, short.decode(u8, &out));
}

test "[unit] - [plain]: decodes byte arrays into one buffer with end offsets" {
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(std.testing.allocator);
    var ends: [3]u32 = undefined;
    const src = [_]u8{ 2, 0, 0, 0, 'h', 'i', 0, 0, 0, 0, 3, 0, 0, 0, 'a', 'b', 'c' };
    try std.testing.expectEqual(Decoded{ .values = 3, .bytes = src.len }, try decodeByteArrays(std.testing.allocator, &src, &ends, &bytes, false));
    try std.testing.expectEqualSlices(u32, &.{ 2, 2, 5 }, &ends);
    try std.testing.expectEqualStrings("hiabc", bytes.items);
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

test "[unit] - [dictionary trial]: a dictionary pays when few of the values to come are new" {
    const distinct: DictionaryTrial = .{ .values = 8192, .new = .{ 4096, 4096 }, .plain = 65_536, .indices = 13_315, .added = 65_536 };
    for ([_]usize{ 0, 8192, 1 << 20 }) |ahead| try std.testing.expect(distinct.share(ahead, true) > 1.2);
    const drawn: DictionaryTrial = .{ .values = 8192, .new = .{ 3704, 3018 }, .plain = 65_536, .indices = 13_315, .added = 53_776 };
    try std.testing.expect(drawn.share(0, true) > 1);
    try std.testing.expect(drawn.share(1 << 17, true) < 0.4);
    const known: DictionaryTrial = .{ .values = 8192, .new = .{ 0, 0 }, .plain = 65_536, .indices = 14_339, .added = 0 };
    try std.testing.expect(known.share(1 << 17, false) < 0.22);
    try std.testing.expect(distinct.share(1 << 17, false) > 1.2);
    const alike: DictionaryTrial = .{ .values = 8192, .new = .{ 1, 0 }, .plain = 60, .indices = 100, .added = 10 };
    try std.testing.expect(alike.share(1 << 17, true) > 1.6);
}

fn indexOf(b: *DictionaryBuilder, value: []const u8) !u32 {
    if (b.isShort()) {
        var index: [1]u32 = undefined;
        try b.addShort(std.testing.allocator, value, &index);
        return index[0];
    }
    var found: [1]DictionaryBuilder.Found = undefined;
    try b.find(std.testing.allocator, &.{value}, &found);
    return found[0].index;
}

test "[unit] - [dictionary encoder]: entries follow first use and repeats share an index" {
    var b: DictionaryBuilder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(true, 0);
    try std.testing.expectEqual(@as(u32, 0), try indexOf(&b, "ab"));
    try std.testing.expectEqual(@as(u32, 1), try indexOf(&b, ""));
    try std.testing.expectEqual(@as(u32, 0), try indexOf(&b, "ab"));
    try std.testing.expectEqual(@as(u32, 2), try indexOf(&b, "cde"));
    try std.testing.expectEqual(@as(usize, 3), b.count);
    try std.testing.expectEqualSlices(u8, &.{ 2, 0, 0, 0, 'a', 'b', 0, 0, 0, 0, 3, 0, 0, 0, 'c', 'd', 'e' }, b.plain.items);
}

fn expectFirstUse(b: *DictionaryBuilder, random: std.Random, width: ?usize, values: []const []const u8) !void {
    const gpa = std.testing.allocator;
    var seen: std.StringHashMapUnmanaged(u32) = .empty;
    defer seen.deinit(gpa);
    var page: std.StringHashMapUnmanaged(void) = .empty;
    defer page.deinit(gpa);
    var expected: std.ArrayList(u8) = .empty;
    defer expected.deinit(gpa);
    b.reset(width == null, width orelse 0);
    var at: usize = 0;
    while (at < values.len) {
        const wanted = if (random.boolean()) DictionaryBuilder.block else random.uintAtMost(usize, DictionaryBuilder.block);
        const part = values[at..][0..@min(values.len - at, wanted)];
        at += part.len;
        var indices: [DictionaryBuilder.block]u32 = undefined;
        var found: [DictionaryBuilder.block]DictionaryBuilder.Found = undefined;
        if (b.isShort()) {
            var run: std.ArrayList(u8) = .empty;
            defer run.deinit(gpa);
            for (part) |value| try run.appendSlice(gpa, value);
            try b.addShort(gpa, run.items, indices[0..part.len]);
        } else {
            try b.find(gpa, part, found[0..part.len]);
            for (part, found[0..part.len], indices[0..part.len]) |value, one, *index| {
                try std.testing.expectEqual(page.contains(value), one.on_page);
                try page.put(gpa, value, {});
                index.* = one.index;
            }
        }
        for (part, indices[0..part.len]) |value, index| {
            const entry = try seen.getOrPut(gpa, value);
            if (!entry.found_existing) {
                entry.value_ptr.* = seen.count() - 1;
                if (width == null) try expected.appendSlice(gpa, &std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(value.len))));
                try expected.appendSlice(gpa, value);
            }
            try std.testing.expectEqual(entry.value_ptr.*, index);
        }
        if (random.uintLessThan(u8, 6) > 0) continue;
        b.newPage();
        page.clearRetainingCapacity();
    }
    try std.testing.expectEqual(@as(usize, seen.count()), b.count);
    try std.testing.expectEqualSlices(u8, expected.items, b.plain.items);
}

test "[property] - [dictionary encoder]: values of every width get their index of first use" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var b: DictionaryBuilder = .{};
    defer b.deinit(gpa);
    var pool: [600]u8 = undefined;
    random.bytes(&pool);
    var values: [900][]const u8 = undefined;
    for ([_]?usize{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 16, 17, 40, null }) |width| {
        for (&values, 0..) |*value, i| {
            const length = width orelse random.uintAtMost(usize, 40);
            value.* = if (i % 200 > 80) values[i - 1] else pool[random.uintAtMost(usize, pool.len - length)..][0..length];
        }
        try expectFirstUse(&b, random, width, &values);
    }
}

test "[property] - [dictionary encoder]: short values that share a half stay apart in a large table" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var b: DictionaryBuilder = .{};
    defer b.deinit(gpa);
    inline for (.{ u32, u64 }) |Word| {
        b.reset(false, @sizeOf(Word));
        var values: [5000]Word = undefined;
        for (&values, 0..) |*value, i| value.* = if (i % 2 == 0) @intCast(i) else @as(Word, @intCast(i)) << (@bitSizeOf(Word) / 2) | 1;
        random.shuffle(Word, &values);
        var first: [values.len]u32 = undefined;
        var again: [values.len]u32 = undefined;
        try b.addShort(gpa, std.mem.sliceAsBytes(&values), &first);
        try b.addShort(gpa, std.mem.sliceAsBytes(&values), &again);
        for (first, again, 0..) |one, two, i| {
            try std.testing.expectEqual(@as(u32, @intCast(i)), one);
            try std.testing.expectEqual(one, two);
        }
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&values), b.plain.items);
    }
}

test "[edge] - [dictionary encoder]: a large table fills to five eighths before it doubles" {
    const gpa = std.testing.allocator;
    var b: DictionaryBuilder = .{};
    defer b.deinit(gpa);
    b.reset(false, 4);
    const values = try gpa.alloc(u32, 41_000);
    defer gpa.free(values);
    for (values, 0..) |*value, i| value.* = @intCast(i * 7);
    const indices = try gpa.alloc(u32, values.len);
    defer gpa.free(indices);
    const most = 65_536 / 8 * 5;
    try b.addShort(gpa, std.mem.sliceAsBytes(values[0..most]), indices[0..most]);
    try std.testing.expectEqual(@as(usize, 65_536), b.slots.len);
    try b.addShort(gpa, std.mem.sliceAsBytes(values[most..]), indices[most..]);
    try std.testing.expectEqual(@as(usize, 131_072), b.slots.len);
    for (0..2) |_| {
        for (indices, 0..) |index, i| try std.testing.expectEqual(@as(u32, @intCast(i)), index);
        try b.addShort(gpa, std.mem.sliceAsBytes(values), indices);
    }
}

test "[edge] - [dictionary encoder]: different values with one tag or one hash get their own index" {
    const gpa = std.testing.allocator;
    var b: DictionaryBuilder = .{};
    defer b.deinit(gpa);
    const factor: u64 = 0x9e3779b97f4a7c15;
    var inverse: u64 = factor;
    for (0..5) |_| inverse *%= 2 -% factor *% inverse;
    var words: [100]u64 = undefined;
    for (&words, 0..) |*word, i| {
        const mixed = (0x12345678_9abcde << 8 | @as(u64, i)) *% inverse;
        word.* = mixed ^ mixed >> 32;
        try std.testing.expectEqual(@as(u64, 0x12345678_9abcde), DictionaryBuilder.hashOfWord(word.*) >> 8);
    }
    b.reset(false, 8);
    for (0..2) |_| {
        var indices: [words.len]u32 = undefined;
        try b.addShort(gpa, std.mem.sliceAsBytes(&words), &indices);
        for (indices, 0..) |index, i| try std.testing.expectEqual(@as(u32, @intCast(i)), index);
    }

    var one: [32]u8 = @splat('a');
    std.mem.writeInt(u64, one[0..8], 0xe7037ed1a0b428db, .little);
    var two = one;
    two[8] = 'b';
    try std.testing.expectEqual(DictionaryBuilder.keyOf(&one), DictionaryBuilder.keyOf(&two));
    b.reset(true, 0);
    for (0..2) |_| {
        try std.testing.expectEqual(@as(u32, 0), try indexOf(&b, &one));
        try std.testing.expectEqual(@as(u32, 1), try indexOf(&b, &two));
    }
}

test "[unit] - [dictionary encoder]: the table grows and every value keeps its index" {
    var b: DictionaryBuilder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(true, 0);
    for (0..2000) |i| {
        var text: [16]u8 = undefined;
        const value = try std.fmt.bufPrint(&text, "value-{d}", .{i});
        try std.testing.expectEqual(@as(u32, @intCast(i)), try indexOf(&b, value));
    }
    for (0..2000) |i| {
        var text: [16]u8 = undefined;
        const value = try std.fmt.bufPrint(&text, "value-{d}", .{i});
        try std.testing.expectEqual(@as(u32, @intCast(i)), try indexOf(&b, value));
    }
    try std.testing.expectEqual(@as(usize, 2000), b.count);
}

test "[edge] - [dictionary encoder]: pages are told apart after their number wraps" {
    var b: DictionaryBuilder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(true, 0);
    _ = try indexOf(&b, "first");
    b.page = std.math.maxInt(u32);
    _ = try indexOf(&b, "last");
    b.newPage();
    var found: [3]DictionaryBuilder.Found = undefined;
    try b.find(std.testing.allocator, &.{ "first", "last", "first" }, &found);
    for (found, [_]u32{ 0, 1, 0 }, [_]bool{ false, false, true }) |one, index, on_page| {
        try std.testing.expectEqual(DictionaryBuilder.Found{ .index = index, .on_page = on_page }, one);
    }
}

test "[edge] - [dictionary encoder]: fixed-width values compare by bit pattern" {
    var b: DictionaryBuilder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(false, 8);
    const zero: [8]u8 = @bitCast(@as(f64, 0.0));
    const negative_zero: [8]u8 = @bitCast(@as(f64, -0.0));
    const nan_a: [8]u8 = @bitCast(@as(u64, 0x7ff8_0000_0000_0001));
    const nan_b: [8]u8 = @bitCast(@as(u64, 0x7ff8_0000_0000_0002));
    try std.testing.expectEqual(@as(u32, 0), try indexOf(&b, &zero));
    try std.testing.expectEqual(@as(u32, 1), try indexOf(&b, &negative_zero));
    try std.testing.expectEqual(@as(u32, 2), try indexOf(&b, &nan_a));
    try std.testing.expectEqual(@as(u32, 3), try indexOf(&b, &nan_b));
    try std.testing.expectEqual(@as(u32, 1), try indexOf(&b, &negative_zero));
    try std.testing.expectEqual(@as(usize, 32), b.plain.items.len);
}

test "[unit] - [dictionary]: gathers byte arrays into one buffer" {
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(std.testing.allocator);
    var ends: [3]u32 = undefined;
    var decoder = try RleDecoder.init(&.{ 0x03, 0x12, 0x00 }, 2);
    try gatherByteArrays(std.testing.allocator, &.{ 2, 2, 5 }, "abcde", &decoder, &ends, &bytes);
    try std.testing.expectEqualStrings("cdeab", bytes.items);
    try std.testing.expectEqualSlices(u32, &.{ 3, 5, 5 }, &ends);

    var short = try RleDecoder.init(&.{ 0x03, 0x12, 0x00 }, 2);
    try std.testing.expectError(error.CorruptPage, gatherByteArrays(std.testing.allocator, &.{ 2, 2 }, "ab", &short, ends[0..1], &bytes));
}

fn expectByteGather(dictionary: []const u8, ends: []const u32, indices: [8]u8) !void {
    const gpa = std.testing.allocator;
    var expected: std.ArrayList(u8) = .empty;
    defer expected.deinit(gpa);
    var expected_ends: [8]u32 = undefined;
    for (indices, &expected_ends) |index, *end| {
        const from = if (index == 0) 0 else ends[index - 1];
        try expected.appendSlice(gpa, dictionary[from..ends[index]]);
        end.* = @intCast(expected.items.len);
    }

    var encoded: [9]u8 = undefined;
    encoded[0] = 0x03;
    @memcpy(encoded[1..], &indices);
    var padded: [128]u8 = @splat(0);
    @memcpy(padded[0..dictionary.len], dictionary);
    for ([_][]const u8{ padded[0 .. dictionary.len + copy_window], dictionary }) |source| {
        var decoder = try RleDecoder.init(&encoded, 8);
        var bytes: std.ArrayList(u8) = .empty;
        defer bytes.deinit(gpa);
        var got_ends: [8]u32 = undefined;
        try gatherByteArrays(gpa, ends, source, &decoder, &got_ends, &bytes);
        try std.testing.expectEqualStrings(expected.items, bytes.items);
        try std.testing.expectEqualSlices(u32, &expected_ends, &got_ends);
    }
}

test "[unit] - [dictionary]: byte arrays gather through fixed windows of 8, 16 and 32 bytes" {
    const short = "a" ++ "bc" ++ "defghijk";
    try expectByteGather(short, &.{ 1, 3, short.len }, .{ 2, 0, 2, 1, 0, 2, 1, 2 });

    const medium = "123456789" ++ "abcdefghijklmnop";
    try expectByteGather(medium, &.{ 9, medium.len }, .{ 1, 0, 1, 1, 0, 0, 1, 0 });

    const long = "ABCDEFGHIJKLMNOPQ" ++ "0123456789abcdefghijklmnopqrstuv";
    try expectByteGather(long, &.{ 17, long.len }, .{ 0, 1, 1, 0, 1, 0, 0, 1 });

    const longer = "q" ++ @as([33]u8, @splat('z'));
    try expectByteGather(longer, &.{ 1, longer.len }, .{ 1, 0, 1, 1, 0, 1, 0, 0 });
}

test "[unit] - [dictionary encoder]: indices decode back through the reader's decoder" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    const zeros: [5]u32 = @splat(0);
    try encodeIndices(&out.writer, &zeros, 1);
    try std.testing.expectEqualSlices(u8, &.{ 0, 3 }, out.written());
    var decoded: [5]u32 = undefined;
    try decodeWritten(out.written(), &decoded);
    try std.testing.expectEqualSlices(u32, &zeros, &decoded);

    var indices: [700]u32 = undefined;
    for (&indices, 0..) |*index, i| index.* = if (i < 300) 7 else @intCast((i * 37) % 300);
    out.clearRetainingCapacity();
    try encodeIndices(&out.writer, &indices, 300);
    var back: [700]u32 = undefined;
    try decodeWritten(out.written(), &back);
    try std.testing.expectEqualSlices(u32, &indices, &back);
}

fn decodeWritten(src: []const u8, out: []u32) !void {
    var decoder = try RleDecoder.init(src[1..], src[0]);
    try decoder.decode(u32, out);
}

fn decodeDelta(comptime T: type, src: []const u8, out: []T) Error!usize {
    if (out.len == 0 and src.len == 0) return 0;
    var d: DeltaDecoder = .{ .src = src };
    try d.start();
    if (d.count != out.len) return error.CorruptPage;
    try d.next(T, out);
    return d.pos;
}

test "[unit] - [delta encoder]: a block round-trips through the decoder" {
    const values = [_]i32{ 7, 7, 8, 10, 10, 3, -5, 2147483647, -2147483648, 0 };
    var buffer: [512]u8 = undefined;
    var out = std.Io.Writer.fixed(&buffer);
    try encodeBinaryPacked(i32, &out, &values);
    var decoded: [values.len]i32 = undefined;
    try std.testing.expectEqual(out.buffered().len, try decodeDelta(i32, out.buffered(), &decoded));
    try std.testing.expectEqualSlices(i32, &values, &decoded);
}

test "[property] - [delta encoder]: random integers round-trip across blocks and widths" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var buffer: [4096]u8 = undefined;
    var values: [400]i64 = undefined;
    var narrow: [400]i32 = undefined;
    for (0..200) |round| {
        const spread: u6 = @intCast(round % 63);
        var previous: i64 = 0;
        for (&values) |*value| {
            const step: i64 = @bitCast(random.uintLessThan(u64, @as(u64, 1) << spread));
            previous +%= step -% ((@as(i64, 1) << spread) >> 1);
            value.* = previous;
        }
        var out = std.Io.Writer.fixed(&buffer);
        const count = 1 + round % values.len;
        try encodeBinaryPacked(i64, &out, values[0..count]);
        var decoded: [400]i64 = undefined;
        _ = try decodeDelta(i64, out.buffered(), decoded[0..count]);
        try std.testing.expectEqualSlices(i64, values[0..count], decoded[0..count]);

        for (&narrow, values[0..narrow.len]) |*value, wide| value.* = @truncate(wide);
        var narrow_out = std.Io.Writer.fixed(&buffer);
        try encodeBinaryPacked(i32, &narrow_out, narrow[0..count]);
        var narrow_decoded: [400]i32 = undefined;
        _ = try decodeDelta(i32, narrow_out.buffered(), narrow_decoded[0..count]);
        try std.testing.expectEqualSlices(i32, narrow[0..count], narrow_decoded[0..count]);
    }
}

fn plainRecords(allocator: std.mem.Allocator, strings: []const []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    for (strings) |text| {
        var length: [4]u8 = undefined;
        std.mem.writeInt(u32, &length, @intCast(text.len), .little);
        try out.appendSlice(allocator, &length);
        try out.appendSlice(allocator, text);
    }
    return out.toOwnedSlice(allocator);
}

test "[property] - [delta stepping]: differences of every width give their values in any steps" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var values: [300]i64 = undefined;
    var buffer: [4096]u8 = undefined;
    for (0..65) |width| {
        const mask = if (width == 0) 0 else @as(u64, std.math.maxInt(u64)) >> @intCast(64 - width);
        const least = random.int(i64);
        values[0] = random.int(i64);
        for (values[1..], values[0 .. values.len - 1]) |*value, before| value.* = before +% least +% @as(i64, @bitCast(random.int(u64) & mask));
        const count = random.intRangeAtMost(usize, 1, values.len);
        var out = std.Io.Writer.fixed(&buffer);
        try encodeBinaryPacked(i64, &out, values[0..count]);
        const end = out.end;
        random.bytes(buffer[end..][0..16]);
        for ([_]usize{ end, end + 1, end + 16 }) |length| {
            const src = try std.testing.allocator.dupe(u8, buffer[0..length]);
            defer std.testing.allocator.free(src);
            var decoder: DeltaDecoder = .{ .src = src };
            var decoded: [values.len]i64 = undefined;
            var done: usize = 0;
            while (done < count) {
                const step = @min(count - done, random.uintAtMost(usize, 70));
                try decoder.next(i64, decoded[done..][0..step]);
                done += step;
            }
            try decoder.finish();
            try std.testing.expectEqualSlices(i64, values[0..count], decoded[0..count]);
        }
    }
}

test "[property] - [delta integers]: 32-bit values read the same when a writer counts in 64 bits" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var values: [300]i64 = undefined;
    var buffer: [4096]u8 = undefined;
    for (0..120) |round| {
        const spread = @as(i64, 1) << @intCast(1 + round % 32);
        for (&values) |*value| value.* = if (round % 2 == 0) random.intRangeLessThan(i64, 0, spread) - (1 << 31) else (1 << 32) - 1 - random.intRangeLessThan(i64, 0, spread);
        const count = random.intRangeAtMost(usize, 1, values.len);
        var out = std.Io.Writer.fixed(&buffer);
        try encodeBinaryPacked(i64, &out, values[0..count]);
        var decoder: DeltaDecoder = .{ .src = out.buffered() };
        var decoded: [values.len]i32 = undefined;
        const cut = random.uintAtMost(usize, count);
        try decoder.next(i32, decoded[0..cut]);
        try decoder.next(i32, decoded[cut..count]);
        for (values[0..count], decoded[0..count]) |value, bits_of| try std.testing.expectEqual(@as(i32, @truncate(value)), bits_of);
        var skipped: DeltaDecoder = .{ .src = out.buffered() };
        try std.testing.expectEqual(out.end, try skipped.skipAll(i32));
    }
}

test "[failure] - [delta integers]: sums in 64 bits that no 32-bit value has are corrupt" {
    var buffer: [512]u8 = undefined;
    var decoded: [3]i32 = undefined;
    const most = std.math.maxInt(u32);
    for ([_][3]i64{ .{ most, 0, most }, .{ 0, most, 0 }, .{ std.math.maxInt(i32), std.math.minInt(i32), std.math.maxInt(i32) } }) |values| {
        var out = std.Io.Writer.fixed(&buffer);
        try encodeBinaryPacked(i64, &out, &values);
        _ = try decodeDelta(i32, out.buffered(), &decoded);
        for (values, decoded) |value, bits_of| try std.testing.expectEqual(@as(i32, @truncate(value)), bits_of);
    }
    for ([_][3]i64{
        .{ most + 1, 0, 0 },                .{ std.math.minInt(i32) - 1, 0, 0 },
        .{ most, 0, most + 1 },             .{ most, -1, most },
        .{ std.math.minInt(i32), most, 0 },
    }) |values| {
        var out = std.Io.Writer.fixed(&buffer);
        try encodeBinaryPacked(i64, &out, &values);
        try std.testing.expectError(error.CorruptPage, decodeDelta(i32, out.buffered(), &decoded));
    }
}

test "[unit] - [delta encoder]: length and prefix byte arrays round-trip" {
    const strings = [_][]const u8{ "apple", "applesauce", "apply", "", "banana", "band", "band" };
    const plain = try plainRecords(std.testing.allocator, &strings);
    defer std.testing.allocator.free(plain);
    var buffer: [256]u8 = undefined;

    var out = std.Io.Writer.fixed(&buffer);
    try encodeLengthByteArray(std.testing.allocator, &out, plain, strings.len);
    var lengths: [strings.len]i32 = undefined;
    const used = try decodeDelta(i32, out.buffered(), &lengths);
    var at = used;
    for (strings, 0..) |text, i| {
        try std.testing.expectEqual(@as(i32, @intCast(text.len)), lengths[i]);
        try std.testing.expectEqualStrings(text, out.buffered()[at..][0..text.len]);
        at += text.len;
    }
    try std.testing.expectEqual(out.buffered().len, at);

    var prefix_out = std.Io.Writer.fixed(&buffer);
    try encodeByteArray(std.testing.allocator, &prefix_out, plain, strings.len, null);
    var prefixes: [strings.len]i32 = undefined;
    const prefix_used = try decodeDelta(i32, prefix_out.buffered(), &prefixes);
    var suffixes: [strings.len]i32 = undefined;
    const suffix_used = prefix_used + try decodeDelta(i32, prefix_out.buffered()[prefix_used..], &suffixes);
    try std.testing.expectEqualSlices(i32, &.{ 0, 5, 4, 0, 0, 3, 4 }, &prefixes);
    try std.testing.expectEqualSlices(i32, &.{ 5, 5, 1, 0, 6, 1, 0 }, &suffixes);
    try std.testing.expectEqualStrings("applesaucey" ++ "banana" ++ "d", prefix_out.buffered()[suffix_used..]);
}

test "[unit] - [delta encoder]: fixed-width values share prefixes and round-trip" {
    const values = [_][3]u8{ "app".*, "ape".*, "ape".*, "zzz".* };
    var buffer: [128]u8 = undefined;
    var out = std.Io.Writer.fixed(&buffer);
    try encodeByteArray(std.testing.allocator, &out, std.mem.sliceAsBytes(&values), values.len, 3);
    var prefixes: [values.len]i32 = undefined;
    const prefix_used = try decodeDelta(i32, out.buffered(), &prefixes);
    var suffixes: [values.len]i32 = undefined;
    const suffix_used = prefix_used + try decodeDelta(i32, out.buffered()[prefix_used..], &suffixes);
    try std.testing.expectEqualSlices(i32, &.{ 0, 2, 3, 0 }, &prefixes);
    try std.testing.expectEqualSlices(i32, &.{ 3, 1, 0, 3 }, &suffixes);
    try std.testing.expectEqualStrings("appezzz", out.buffered()[suffix_used..]);
}

test "[edge] - [delta integers]: wraps physical values and rejects truncated miniblocks" {
    const encoded = [_]u8{ 0x80, 1, 4, 3, 2, 2, 0, 0xff, 0xff, 0xff };
    var values: [3]i32 = undefined;
    try std.testing.expectEqual(encoded.len, try decodeDelta(i32, &encoded, &values));
    try std.testing.expectEqualSlices(i32, &.{ 1, 2, 3 }, &values);
    for (0..encoded.len) |end| try std.testing.expectError(error.CorruptPage, decodeDelta(i32, encoded[0..end], &values));
    const wrapping = [_]u8{ 0x80, 1, 4, 2, 0xfe, 0xff, 0xff, 0xff, 0x0f, 2, 0, 0, 0, 0 };
    var pair: [2]i32 = undefined;
    _ = try decodeDelta(i32, &wrapping, &pair);
    try std.testing.expectEqualSlices(i32, &.{ std.math.maxInt(i32), std.math.minInt(i32) }, &pair);
}

test "[failure] - [delta integers]: a header whose blocks do not divide into miniblocks of 32 is corrupt" {
    var out: [1]i64 = undefined;
    for ([_]struct { block: u64, minis: u64, valid: bool }{
        .{ .block = 128, .minis = 4, .valid = true },
        .{ .block = 128, .minis = 1, .valid = true },
        .{ .block = 0, .minis = 1, .valid = false },
        .{ .block = 64, .minis = 2, .valid = false },
        .{ .block = 1 << 32, .minis = 4, .valid = false },
        .{ .block = 128, .minis = 0, .valid = false },
        .{ .block = 4224, .minis = 130, .valid = false },
        .{ .block = 128, .minis = 8, .valid = false },
    }) |case| {
        var bytes: [32]u8 = undefined;
        var header = std.Io.Writer.fixed(&bytes);
        for ([_]u64{ case.block, case.minis, 1, 14 }) |number| try header.writeUleb128(number);
        const result = decodeDelta(i64, header.buffered(), &out);
        if (case.valid) {
            try std.testing.expectEqual(header.buffered().len, try result);
            try std.testing.expectEqual(@as(i64, 7), out[0]);
        } else try std.testing.expectError(error.CorruptPage, result);
    }
}

test "[property] - [delta stepping]: steps and skips agree with one-shot decoding" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for (0..300) |_| {
        const width: u8 = random.uintAtMost(u8, 16);
        const count = random.intRangeAtMost(usize, 1, 97);
        const min_delta = random.intRangeAtMost(i64, -100, 100);
        var offsets: [96]u64 = undefined;
        for (offsets[0 .. count - 1]) |*offset| {
            offset.* = if (width == 0) 0 else random.uintAtMost(u64, (@as(u64, 1) << @intCast(width)) - 1);
        }
        var encoded: [512]u8 = undefined;
        const len = encodeDeltas(&encoded, 7, min_delta, width, offsets[0 .. count - 1], count);
        var expected: [97]i32 = undefined;
        expected[0] = 7;
        for (1..count) |i| expected[i] = expected[i - 1] +% @as(i32, @intCast(min_delta)) +% @as(i32, @intCast(offsets[i - 1]));

        var whole: [97]i32 = undefined;
        try std.testing.expectEqual(len, try decodeDelta(i32, encoded[0..len], whole[0..count]));
        try std.testing.expectEqualSlices(i32, expected[0..count], whole[0..count]);

        var stepped: DeltaDecoder = .{ .src = encoded[0..len] };
        const cut = random.uintAtMost(usize, count);
        var split: [97]i32 = undefined;
        try stepped.next(i32, split[0..cut]);
        try stepped.next(i32, split[cut..count]);
        try std.testing.expectEqualSlices(i32, expected[0..count], split[0..count]);
        try stepped.finish();

        var skipped: DeltaDecoder = .{ .src = encoded[0..len] };
        try std.testing.expectEqual(len, try skipped.skipAll(i32));
        try skipped.finish();
    }
}

fn encodeDeltas(out: []u8, first: i32, min_delta: i64, width: u8, offsets: []const u64, count: usize) usize {
    var n: usize = 0;
    n += putVarint(out[n..], 128);
    n += putVarint(out[n..], 4);
    n += putVarint(out[n..], count);
    n += putVarint(out[n..], zigzag(first));
    if (count < 2) return n;
    n += putVarint(out[n..], zigzag(min_delta));
    @memset(out[n..][0..4], width);
    n += 4;
    const per_mini = 32;
    const mini_bytes = per_mini / 8 * @as(usize, width);
    var mini: usize = 0;
    while (mini * per_mini < offsets.len) : (mini += 1) {
        @memset(out[n..][0..mini_bytes], 0);
        for (0..per_mini) |i| {
            const index = mini * per_mini + i;
            if (index >= offsets.len) break;
            for (0..width) |b| {
                const bit = i * width + b;
                if ((offsets[index] >> @intCast(b)) & 1 == 1) out[n + bit / 8] |= @as(u8, 1) << @intCast(bit % 8);
            }
        }
        n += mini_bytes;
    }
    return n;
}

fn zigzag(value: i64) u64 {
    return @bitCast((value << 1) ^ (value >> 63));
}

fn putVarint(out: []u8, value: u64) usize {
    var v = value;
    var n: usize = 0;
    while (true) {
        const byte: u8 = @truncate(v & 0x7f);
        v >>= 7;
        if (v == 0) {
            out[n] = byte;
            return n + 1;
        }
        out[n] = byte | 0x80;
        n += 1;
    }
}

const alp_example = [_]u8{ 0, 0, 3, 4, 0, 0, 0, 4, 0, 0, 0 } ++ [_]u8{ 4, 3, 1, 0, 0x07, 0x0d, 0, 0, 0, 0, 0, 0, 15 } ++
    [_]u8{ 0x91, 0xad, 0xc8, 0x56, 0x28, 0x15, 0, 0 } ++ [_]u8{ 1, 0 } ++ [_]u8{ 1, 0, 0, 0, 0, 0, 0xf8, 0x7f };

test "[unit] - [alp]: decodes the worked example of the format, a NaN with its bits" {
    var decoder: AlpDecoder = try .init(&alp_example);
    try std.testing.expectEqual(@as(usize, 4), decoder.nextCount());
    var out: [4]f64 = undefined;
    try decoder.next(f64, &out);
    try decoder.finish();
    try std.testing.expectEqualSlices(u64, &.{ @bitCast(@as(f64, 1500.0)), 0x7ff8000000000001, @bitCast(@as(f64, 2500.0)), @bitCast(@as(f64, 333.5)) }, @ptrCast(&out));
}

test "[property] - [alp]: vectors of every width and power give the values that the format defines" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    inline for (.{ f32, f64 }) |F| {
        const U = @Int(.unsigned, @bitSizeOf(F));
        const I = @Int(.signed, @bitSizeOf(F));
        for (0..@bitSizeOf(F) + 1) |width| for (0..3) |_| {
            var page: std.ArrayList(u8) = .empty;
            defer page.deinit(gpa);
            const count = random.intRangeAtMost(usize, 1, 300);
            const log = random.intRangeAtMost(u3, 3, 7);
            const longest = @as(usize, 1) << log;
            const vectors = std.math.divCeil(usize, count, longest) catch unreachable;
            try page.appendSlice(gpa, &.{ 0, 0, log, @truncate(count), @intCast(count >> 8), 0, 0 });
            try page.appendNTimes(gpa, 0, 4 * vectors);
            var expected: [300]U = undefined;
            for (0..vectors) |v| {
                std.mem.writeInt(u32, page.items[7 + 4 * v ..][0..4], @intCast(page.items.len - 7), .little);
                const values = expected[longest * v .. @min(count, longest * v + longest)];
                const exponent: u8 = @intCast(random.uintLessThan(usize, tens(F).len));
                const factor = random.uintAtMost(u8, exponent);
                const base: U = @bitCast(random.int(I) >> random.int(std.math.Log2Int(U)));
                const exceptions = random.uintAtMost(u8, 2);
                var number: [8]u8 = undefined;
                const up = try std.fmt.parseFloat(F, try std.fmt.bufPrint(&number, "1e{d}", .{factor}));
                const down = try std.fmt.parseFloat(F, try std.fmt.bufPrint(&number, "1e-{d}", .{exponent}));
                try page.appendSlice(gpa, &.{ exponent, factor, if (values.len < 2) 0 else exceptions, 0 });
                try page.appendSlice(gpa, std.mem.asBytes(&std.mem.nativeToLittle(U, base)));
                try page.append(gpa, @intCast(width));
                var stored: [1024]u8 = @splat(0);
                for (values, 0..) |*value, i| {
                    const difference = if (width == 0) 0 else random.int(U) >> @intCast(@bitSizeOf(U) - width);
                    for (0..width) |bit| stored[(i * width + bit) / 8] |= @as(u8, @truncate(difference >> @intCast(bit) & 1)) << @intCast((i * width + bit) % 8);
                    const integer: F = @floatFromInt(@as(I, @bitCast(base +% difference)));
                    value.* = @bitCast(integer * up * down);
                }
                try page.appendSlice(gpa, stored[0 .. (values.len * width + 7) / 8]);
                if (values.len < 2) continue;
                for (0..exceptions) |place| try page.appendSlice(gpa, &.{ @intCast(place), 0 });
                for (values[0..exceptions]) |*value| {
                    value.* = random.int(U);
                    try page.appendSlice(gpa, std.mem.asBytes(&std.mem.nativeToLittle(U, value.*)));
                }
            }
            var decoder: AlpDecoder = try .init(page.items);
            var out: [300]F = undefined;
            var done: usize = 0;
            while (done < count) : (done += longest) try decoder.next(F, out[done..][0..decoder.nextCount()]);
            try decoder.finish();
            try std.testing.expectEqualSlices(U, expected[0..count], @as([*]const U, @ptrCast(&out))[0..count]);
        };
    }
}

fn decodeAlp(page: []const u8) AlpError!void {
    var decoder: AlpDecoder = try .init(page);
    var out: [8]f64 = undefined;
    while (decoder.nextCount() > 0) try decoder.next(f64, out[0..decoder.nextCount()]);
    try decoder.finish();
}

test "[edge] - [alp]: integers on both sides of 2^51 become the floats that a cast gives" {
    const limit = 1 << 51;
    for ([_]i64{ -limit - 1, -limit, -1, 0, limit - 8, limit - 7, limit, std.math.maxInt(i64) - 7, std.math.minInt(i64) }) |base| {
        const src = [_]u8{ 0b10_001_000, 0b1_100_011_0, 0b111_110_10 } ++ @as([40]u8, @splat(0));
        var out: [8]f64 = undefined;
        unpackDecimals(f64, &out, &src, 3, @bitCast(base), 1, 1);
        for (out, 0..) |value, i| try std.testing.expectEqual(@as(f64, @floatFromInt(base + @as(i64, @intCast(i)))), value);
    }
}

test "[failure] - [alp]: damaged pages are corrupt, and other kinds of ALP unsupported" {
    try decodeAlp(&alp_example);
    try decodeAlp(&.{});
    try decodeAlp(&.{ 0, 0, 10, 0, 0, 0, 0 });
    for (1..alp_example.len) |cut| try std.testing.expectError(error.CorruptPage, decodeAlp(alp_example[0..cut]));
    try std.testing.expectError(error.CorruptPage, decodeAlp(&(alp_example ++ [_]u8{0})));
    const Damage = struct { at: usize, byte: u8 };
    for ([_]Damage{ .{ .at = 2, .byte = 2 }, .{ .at = 2, .byte = 16 }, .{ .at = 6, .byte = 0x80 }, .{ .at = 7, .byte = 5 }, .{ .at = 11, .byte = 19 }, .{ .at = 12, .byte = 5 }, .{ .at = 13, .byte = 5 }, .{ .at = 23, .byte = 65 }, .{ .at = 32, .byte = 4 } }) |damage| {
        var page = alp_example;
        page[damage.at] = damage.byte;
        try std.testing.expectError(error.CorruptPage, decodeAlp(&page));
    }
    for (0..2) |at| {
        var page = alp_example;
        page[at] = 1;
        try std.testing.expectError(error.UnsupportedEncoding, decodeAlp(&page));
    }
}

test "[unit] - [byte stream split encoder]: lane k holds byte k of every value" {
    const plain = [_]u8{ 1, 2, 3, 4, 5, 6, 7, 8 };
    var buffer: [8]u8 = undefined;
    var out = std.Io.Writer.fixed(&buffer);
    try encodeByteStreamSplit(std.testing.allocator, &out, &plain, 4);
    try std.testing.expectEqualSlices(u8, &.{ 1, 5, 2, 6, 3, 7, 4, 8 }, out.buffered());
}
