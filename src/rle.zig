//! Decodes and encodes Parquet's RLE/bit-packed hybrid encoding, used for repetition and
//! definition levels, dictionary indices, and RLE booleans, and
//! decodes the deprecated `BIT_PACKED` level encoding.
//!
//! A decoder borrows its input. Run headers are checked against the bytes
//! that remain; asking for more values than the input holds returns
//! `error.CorruptPage`, and so does a run of a value wider than the bit width,
//! or one of more groups than the input holds.
//! A zero run header ends the data, as it does in parquet-rs and Arrow C++, so
//! asking for more values after it is corrupt. A bit-packed run without a group
//! is corrupt too, as in Arrow C++: no writer has a reason for one.

const std = @import("std");
const builtin = @import("builtin");
const thrift = @import("thrift.zig");

const bits = @import("bits.zig");

pub const Error = error{CorruptPage};

pub const max_bit_width = 32;

/// A run of one repeated value, as returned by `Decoder.takeRepeated`.
pub const Repeated = struct { value: u32, count: usize };

pub const Decoder = struct {
    bytes: []const u8,
    pos: usize = 0,
    bit_width: u6,
    /// Values left in the current run.
    run_left: u64 = 0,
    bit_packed: bool = false,
    rle_value: u32 = 0,
    /// Bit offset of the next bit-packed value, from the start of `bytes`.
    bit_pos: usize = 0,
    /// Values of the current bit-packed run consumed, modulo 8. Zero at a
    /// group boundary.
    phase: u3 = 0,
    /// Bytes of the input after `bytes`, when a caller gives it in parts, see `goOn`.
    more: usize = 0,

    pub fn init(bytes: []const u8, bit_width: u8) Error!Decoder {
        if (bit_width > max_bit_width) return error.CorruptPage;
        return .{ .bytes = bytes, .bit_width = @intCast(bit_width) };
    }

    /// The place in `bytes` of the first byte that is still needed.
    pub fn nextByte(d: *const Decoder) usize {
        return if (d.run_left > 0 and d.bit_packed) d.bit_pos / 8 else d.pos;
    }

    /// Goes on in `bytes`, which begin with the byte at `nextByte` and are followed by `more`.
    /// They must hold all of the values that are asked for until the next call.
    pub fn goOn(d: *Decoder, bytes: []const u8, more: usize) void {
        const passed = d.nextByte();
        d.bytes = bytes;
        d.more = more;
        d.pos -= passed;
        d.bit_pos -|= 8 * passed;
    }

    /// Decodes exactly `out.len` values. `T` must hold every value of
    /// `bit_width` bits; wider stored values are truncated.
    pub fn decode(d: *Decoder, comptime T: type, out: []T) Error!void {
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

    /// Consumes the leading run of repeated values among the next `max`
    /// values: the value and how many of them it covers. Returns null when
    /// the next value is bit-packed, or when `max` is zero.
    pub fn takeRepeated(d: *Decoder, max: usize) Error!?Repeated {
        if (max == 0) return null;
        while (d.run_left == 0) try d.nextRun();
        if (d.bit_packed) return null;
        const n: usize = @intCast(@min(d.run_left, max));
        d.run_left -= n;
        return .{ .value = d.rle_value, .count = n };
    }

    /// Skips `count` values.
    pub fn skip(d: *Decoder, count: usize) Error!void {
        var left = count;
        while (left > 0) {
            if (d.run_left == 0) try d.nextRun();
            const n: usize = @intCast(@min(d.run_left, left));
            if (d.bit_packed) {
                d.bit_pos += n * d.bit_width;
                d.phase +%= @truncate(n);
            }
            d.run_left -= n;
            left -= n;
        }
    }

    fn nextRun(d: *Decoder) Error!void {
        const header = try readUleb32(d.bytes, &d.pos);
        // A zero header ends the data. Callers read a run only for values the
        // data still owes, so the bytes after it are never read as runs. The
        // header 1 is that of a bit-packed run without a group.
        if (header <= 1) return error.CorruptPage;
        const count: u64 = header >> 1;
        if (header & 1 == 1) {
            // `count` groups of 8 values. A writer may stop the final group's
            // bytes early; only the values whose bits are present decode.
            const present = d.bytes.len - d.pos + d.more;
            if ((count - 1) * d.bit_width > present) return error.CorruptPage;
            const bytes: usize = @intCast(@min(count * d.bit_width, present));
            const values = if (d.bit_width == 0) count * 8 else @min(count * 8, @as(u64, bytes) * 8 / d.bit_width);
            d.bit_packed = true;
            d.bit_pos = d.pos * 8;
            d.phase = 0;
            d.pos += bytes;
            d.run_left = values;
        } else {
            const value_bytes = (@as(usize, d.bit_width) + 7) / 8;
            if (value_bytes > d.bytes.len - d.pos) return error.CorruptPage;
            var value: u32 = 0;
            for (d.bytes[d.pos..][0..value_bytes], 0..) |byte, i| value |= @as(u32, byte) << @intCast(i * 8);
            if (@as(u64, value) >> d.bit_width != 0) return error.CorruptPage;
            d.pos += value_bytes;
            d.bit_packed = false;
            d.rle_value = value;
            d.run_left = count;
        }
    }

    /// Decodes `dest.len` values of the current bit-packed run. Whole groups
    /// of 8 values decode with one load per group, when the run's position
    /// is at a group boundary; the values around them decode one at a time.
    fn readPackedRun(d: *Decoder, comptime T: type, dest: []T) void {
        if (d.bit_width == 0) return bits.fillBytes(std.mem.sliceAsBytes(dest), 0);
        var i: usize = 0;
        while (i < dest.len and d.phase != 0) : (i += 1) dest[i] = @truncate(d.readPacked());
        switch (d.bit_width) {
            inline 1...max_bit_width => |width| {
                const rest = d.bytes[d.bit_pos >> 3 ..];
                // Groups whose load stays inside the input. The last values decode one at a time.
                const groups = if (rest.len < loadSize(width)) 0 else @min((dest.len - i) / 8, (rest.len - loadSize(width)) / width + 1);
                for (0..groups) |group| unpack8(width, T, rest[group * width ..], dest[i + 8 * group ..][0..8]);
                i += 8 * groups;
                d.bit_pos += 8 * groups * width;
            },
            else => unreachable,
        }
        while (i < dest.len) : (i += 1) dest[i] = @truncate(d.readPacked());
    }

    /// Reads the next bit-packed value. A value's bits lie inside `bytes`,
    /// and the load reads the eight bytes that start at its first byte, so
    /// it is one unaligned load while those bytes are present.
    fn readPacked(d: *Decoder) u32 {
        if (d.bit_width == 0) return 0;
        const first = d.bit_pos >> 3;
        const shift: u6 = @intCast(d.bit_pos & 7);
        var word: u64 = 0;
        if (first + 8 <= d.bytes.len) {
            word = std.mem.readInt(u64, d.bytes[first..][0..8], .little);
        } else {
            // nextRun limited the run to whole values inside `bytes`, so the
            // value's bits end inside the input; only the load may run short.
            const end = @min(first + 8, d.bytes.len);
            for (d.bytes[first..end], 0..) |byte, i| word |= @as(u64, byte) << @intCast(i * 8);
        }
        d.bit_pos += d.bit_width;
        d.phase +%= 1;
        const mask = (@as(u64, 1) << d.bit_width) - 1;
        return @intCast((word >> shift) & mask);
    }
};

/// Writes `value` to every slot of `dest`, eight slots per store. Runs of
/// dictionary indices and levels are long, and a scalar loop costs a store
/// per slot.
fn fillRun(comptime T: type, dest: []T, value: T) void {
    const splat: @Vector(8, T) = @splat(value);
    var i: usize = 0;
    while (i + 8 <= dest.len) : (i += 8) dest[i..][0..8].* = splat;
    while (i < dest.len) : (i += 1) dest[i] = value;
}

/// Whether one instruction moves any bytes within each half of 32, and another shifts eight
/// numbers, each by a count of its own.
const has_wide_shuffles = builtin.cpu.arch == .x86_64 and builtin.cpu.has(.x86, .avx2);

/// The bytes that `unpack8` reads.
fn loadSize(comptime width: comptime_int) comptime_int {
    if (width <= 4) return 4;
    return if (has_wide_shuffles and width <= 25) width / 2 + 16 else 7 * width / 8 + 8;
}

/// Unpacks 8 values of `width` bits, packed LSB first from the start of
/// `bytes`, which holds at least `loadSize(width)` bytes. Up to 4 bits, the values are one
/// 32-bit word, shifted by a different count in each lane of a vector. Up to 25 bits, a
/// shuffle brings the four bytes that hold a value into its lane. Else each value is one
/// unaligned 64-bit load at its first byte, shifted down to its bit.
fn unpack8(comptime width: comptime_int, comptime T: type, bytes: []const u8, out: *[8]T) void {
    if (width <= 4 or (has_wide_shuffles and width <= 25)) {
        comptime var shifts: [8]u5 = undefined;
        const words: @Vector(8, u32) = if (width <= 4) blk: {
            inline for (&shifts, 0..) |*shift, j| shift.* = j * width;
            break :blk @splat(std.mem.readInt(u32, bytes[0..4], .little));
        } else blk: {
            // The first four values lie in the first 16 bytes, and the others in 16 from the
            // byte on in which the fifth begins.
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

/// Decodes `count` one-bit values into `out` starting at bit `start`, and
/// returns how many are 1. A run value above 1 returns `error.CorruptPage`.
/// The decoder must have been initialized with bit width 1.
pub fn decodeBitmap(bytes: []const u8, count: usize, out: []u8, start: usize) Error!usize {
    var d = try Decoder.init(bytes, 1);
    return decodeBitsFrom(&d, out, start, count);
}

/// Resumable form of `decodeBitmap`: decodes the next `count` one-bit values.
pub fn decodeBitsFrom(d: *Decoder, out: []u8, start: usize, count: usize) Error!usize {
    var done: usize = 0;
    var ones: usize = 0;
    while (done < count) {
        if (d.run_left == 0) try d.nextRun();
        const n: usize = @intCast(@min(d.run_left, count - done));
        if (d.bit_packed) {
            bits.copy(out, start + done, d.bytes, d.bit_pos, n);
            ones += bits.count(d.bytes, d.bit_pos, n);
            d.bit_pos += n;
            d.phase +%= @truncate(n);
        } else {
            bits.fill(out, start + done, n, d.rle_value == 1);
            if (d.rle_value == 1) ones += n;
        }
        d.run_left -= n;
        done += n;
    }
    return ones;
}

/// Resumable decoder of the deprecated `BIT_PACKED` encoding, which packs
/// values from the most significant bit of each byte.
pub const MsbDecoder = struct {
    bytes: []const u8,
    bit_width: u8,
    /// Bit offset of the next value.
    bit_pos: usize = 0,

    pub fn init(bytes: []const u8, bit_width: u8) Error!MsbDecoder {
        if (bit_width > max_bit_width) return error.CorruptPage;
        return .{ .bytes = bytes, .bit_width = bit_width };
    }

    /// Decodes the next `out.len` values. Input that ends early returns
    /// `error.CorruptPage`.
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

/// Checks that the runs of a level section cover `count` values, the page's
/// `num_values`. A bit-packed run holds whole groups of eight, so the final
/// bit-packed run may carry values past `count` as padding; those values are
/// never decoded. A run that begins at or after `count`, a bit-packed run
/// whose groups other than its last are not all present, and runs that end
/// short of `count` are corrupt. A writer may stop the last group's bytes
/// early, and then only the values whose bits are present count. A zero header
/// ends the data, so it must come after the count; zero bytes past the count
/// are padding.
pub fn checkCount(bytes: []const u8, bit_width: u8, count: usize) Error!void {
    const width: u64 = bit_width;
    const want: u64 = count;
    var pos: usize = 0;
    var total: u64 = 0;
    var last_packed = false;
    while (pos < bytes.len) {
        if (total >= want) {
            if (!std.mem.allEqual(u8, bytes[pos..], 0)) return error.CorruptPage;
            break;
        }
        const header = try readUleb32(bytes, &pos);
        if (header <= 1) return error.CorruptPage;
        const runs: u64 = header >> 1;
        if (header & 1 == 1) {
            const avail: u64 = bytes.len - pos;
            const whole = (runs - 1) * width;
            if (avail < whole) return error.CorruptPage;
            const last = @min(width, avail - whole);
            const present = if (width == 0) 8 else @min(8, last * 8 / width);
            total += (runs - 1) * 8 + present;
            pos += @intCast(whole + last);
            last_packed = true;
        } else {
            const value_bytes = (@as(usize, bit_width) + 7) / 8;
            if (value_bytes > bytes.len - pos) return error.CorruptPage;
            pos += value_bytes;
            total += runs;
            last_packed = false;
        }
    }
    if (total == want) return;
    if (last_packed and total > want) return;
    return error.CorruptPage;
}

/// Returns the number of bits needed to store `max_value`.
pub fn bitWidth(max_value: u64) u8 {
    return @intCast(64 - @clz(max_value));
}

/// Encodes `values` as RLE runs and bit-packed runs at `bit_width`. A
/// bit-packed run holds whole groups of 8 values, so a literal run that stops
/// inside a group takes the values it needs from the RLE run after it. Only
/// the final run of a section is zero-padded. The caller has checked that no
/// value needs more than `bit_width` bits.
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
        // The bit-packed run takes whole groups, so it ends where one does, or at a later
        // run when too little is left of this one.
        while (end < values.len and (end - i) % 8 != 0) end = runStart(T, values, std.mem.alignForward(usize, end - i, 8) + i, threshold);
        try writePackedRun(out, values[i..end], bit_width);
        i = end;
    }
}

/// Writes `count` copies of `value` exactly as `encodeHybrid` writes a run of
/// equal values: one RLE run from the threshold on, bit-packed values below it.
/// Below the threshold the values fit a 24-entry buffer.
pub fn encodeHybridRun(out: *std.Io.Writer, value: u16, count: usize, bit_width: u8) std.Io.Writer.Error!void {
    if (count >= minRleRun(bit_width)) return writeRleRun(out, value, count, bit_width);
    var values: [24]u16 = undefined;
    @memset(values[0..count], value);
    return encodeHybrid(u16, out, values[0..count], bit_width);
}

/// A run shorter than this costs more as bit-packed values than as an RLE
/// run. An RLE run costs a header, its value, and a split of the bit-packed
/// run around it, about 3 bytes at width 1; packed values cost `bit_width / 8`
/// bytes each. So the break-even is 24 / bit_width values, and never below one
/// group of 8.
fn minRleRun(bit_width: u8) usize {
    return @max(8, 24 / @max(1, @as(usize, bit_width)));
}

/// Values that are compared at once in the search for runs.
const step = 64;

/// The first position from `from` on where at least `length` values, two or more, are equal,
/// or the end of `values`.
fn runStart(comptime T: type, values: []const T, from: usize, length: usize) usize {
    // As many comparisons of a value with the next one hold in a row.
    const pairs = length - 1;
    var at = from;
    while (at + step < values.len) : (at += step - pairs + 1) {
        const here: @Vector(step, T) = values[at..][0..step].*;
        const next: @Vector(step, T) = values[at + 1 ..][0..step].*;
        // Bit k stands for the first `held` comparisons from value k on, until that is all of them.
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

/// Returns how many leading values of `values` (not empty) are equal.
fn equalRun(comptime T: type, values: []const T) usize {
    var n: usize = 1;
    while (n + step <= values.len) : (n += step) {
        const equal: u64 = @bitCast(@as(@Vector(step, T), values[n..][0..step].*) == @as(@Vector(step, T), @splat(values[0])));
        if (equal != std.math.maxInt(u64)) return n + @ctz(~equal);
    }
    while (n < values.len and values[n] == values[0]) n += 1;
    return n;
}

const writeUleb = thrift.writeUleb;

fn writeRleRun(out: *std.Io.Writer, value: anytype, count: usize, bit_width: u8) std.Io.Writer.Error!void {
    try writeUleb(out, @as(u64, count) << 1);
    const word: u32 = @intCast(value);
    for (0..(@as(usize, bit_width) + 7) / 8) |byte| {
        try out.writeByte(@truncate(word >> @intCast(8 * byte)));
    }
}

/// Failures of `encodeBooleans`: scratch memory, the sink, and a section too
/// long for its 4-byte length.
pub const BooleanError = std.Io.Writer.Error || std.mem.Allocator.Error || error{PageTooLarge};

/// Appends `count` PLAIN booleans, bit `i` of `plain` being value `i`, as one
/// RLE boolean section: a 4-byte little-endian length, then the hybrid at bit
/// width 1.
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
    var decoder = try Decoder.init(written[4..], 1);
    var values: [9]u8 = undefined;
    try decoder.decode(u8, &values);
    try std.testing.expectEqualSlices(u8, &.{ 0, 1, 1, 0, 0, 1, 0, 1, 1 }, &values);
}

/// Whether at least `length` values from `from` on are equal.
fn repeats(values: []const u32, from: usize, length: usize) bool {
    return from + length <= values.len and std.mem.allEqual(u32, values[from..][0..length], values[from]);
}

/// Writes the hybrid of `values` one value and one bit at a time and returns its length. An
/// RLE run stands wherever enough values repeat, and a bit-packed run takes groups of eight
/// until one begins where they do.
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
            // A run about as long as the shortest RLE run or much longer, or a stretch of two values.
            const length = @min(count - i, 1 + random.uintAtMost(usize, if (random.uintLessThan(u8, 4) == 0) 150 else 26));
            const one = random.uintAtMost(u32, largest);
            const other = if (random.boolean()) one else random.uintAtMost(u32, largest);
            for (values[i..][0..length]) |*value| value.* = if (random.boolean()) one else other;
            i += length;
        }
        for (narrow[0..count], values[0..count]) |*value, wide| value.* = @intCast(wide);
        var expected: [4096]u8 = undefined;
        const length = hybridByBits(&expected, values[0..count], width);
        // A sink with no byte to spare takes the last group in its own size.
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
            // Alternate long runs of one value with random stretches.
            value.* = if ((i / 37) % 2 == 0) @intCast((i / 37) % limit) else @intCast(random.uintLessThan(u64, limit));
        }
        var out = std.Io.Writer.fixed(&out_buffer);
        try encodeHybrid(u32, &out, &values, width);
        var decoder = try Decoder.init(out.buffered(), width);
        var decoded: [700]u32 = undefined;
        try decoder.decode(u32, &decoded);
        try std.testing.expectEqualSlices(u32, &values, &decoded);
    }
}

/// Packs `values` least significant bit first, 8 values per group of
/// `bit_width` bytes. The last group is zero-filled.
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

/// Packs the groups of `values` one after another. A group is written as a `Packed` word,
/// whose end the next group overlaps, as long as `dst` has room for a whole one.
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

/// Eight values as the low `8 * width` bits of a word. Neighbours are joined three times, and
/// each time the upper of two moves down to where the lower one ends.
inline fn packGroup(comptime Packed: type, comptime T: type, group: [8]T, width: u6) Packed {
    const values: @Vector(8, T) = group;
    if (Packed == u64) {
        const bytes: u64 = @bitCast(@as(@Vector(8, u8), @truncate(values)));
        const pairs = (bytes & 0x00ff00ff00ff00ff) | (bytes & 0xff00ff00ff00ff00) >> (8 - width);
        const fours = (pairs & 0x0000ffff0000ffff) | (pairs & 0xffff0000ffff0000) >> (16 - 2 * width);
        return (fours & 0x00000000ffffffff) | (fours & 0xffffffff00000000) >> (32 - 4 * width);
    }
    // Words of 64 bits hold four values of up to 16 bits each, or two of up to 32.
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

test "[unit] - [rle hybrid]: decodes the spec's bit-packed example and RLE runs" {
    // Parquet Encodings.md: values 0..7 with bit width 3, one bit-packed
    // group (header 0x03), packed LSB first as 0x88 0xc6 0xfa.
    var d = try Decoder.init(&.{ 0x03, 0x88, 0xc6, 0xfa }, 3);
    var out: [8]u32 = undefined;
    try d.decode(u32, &out);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 2, 3, 4, 5, 6, 7 }, &out);

    // RLE run of 5 copies of 0x0102 at bit width 9, then 3 bit-packed values.
    var mixed = try Decoder.init(&.{ 0x0a, 0x02, 0x01, 0x03, 0x01, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00 }, 9);
    var levels: [8]u16 = undefined;
    try mixed.decode(u16, &levels);
    try std.testing.expectEqualSlices(u16, &.{ 0x102, 0x102, 0x102, 0x102, 0x102, 1, 2, 0 }, &levels);
}

test "[unit] - [rle hybrid]: takeRepeated stops at the run and at bit-packed values" {
    // Bit width 2: an RLE run of five 2s, then one bit-packed group 0,1,2,0,1,2,0,1.
    var d = try Decoder.init(&.{ 0x0a, 0x02, 0x03, 0x24, 0x49 }, 2);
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
    var d = try Decoder.init(&.{ 0x08, 0x03 }, 0);
    var out: [12]u32 = undefined;
    try d.decode(u32, &out);
    try std.testing.expectEqualSlices(u32, &@as([12]u32, @splat(0)), &out);
}

test "[failure] - [rle hybrid]: rejects data that ends before the requested count" {
    var d = try Decoder.init(&.{ 0x03, 0x88 }, 3);
    var out: [8]u32 = undefined;
    // One of the group's three bytes is present, so two values decode
    // before the input ends.
    try std.testing.expectError(error.CorruptPage, d.decode(u32, &out));
    var short_rle = try Decoder.init(&.{ 0x04, 0x01 }, 9);
    try std.testing.expectError(error.CorruptPage, short_rle.decode(u32, out[0..1]));
    try std.testing.expectError(error.CorruptPage, Decoder.init(&.{}, 33));
    var no_header = try Decoder.init(&.{}, 1);
    try std.testing.expectError(error.CorruptPage, no_header.decode(u32, out[0..1]));
}

test "[failure] - [rle hybrid]: a run's value must fit the bit width" {
    // Runs of eight values: 20 at one bit, 4 at two, and 4096 at twelve.
    for ([_]struct { width: u8, bytes: []const u8 }{ .{ .width = 1, .bytes = &.{ 16, 20 } }, .{ .width = 2, .bytes = &.{ 16, 4 } }, .{ .width = 12, .bytes = &.{ 16, 0, 0x10 } } }) |case| {
        var d = try Decoder.init(case.bytes, case.width);
        var out: [8]u32 = undefined;
        try std.testing.expectError(error.CorruptPage, d.decode(u32, &out));
        d = try Decoder.init(case.bytes, case.width);
        try std.testing.expectError(error.CorruptPage, d.takeRepeated(8));
    }
    var widest = try Decoder.init(&.{ 16, 0xff, 0xff, 0xff, 0xff }, 32);
    try std.testing.expectEqual(@as(u32, 0xffff_ffff), (try widest.takeRepeated(8)).?.value);
}

test "[failure] - [level runs]: runs must hold exactly the page's value count" {
    // Width 1: an RLE run of two 1s, then an RLE run of two 0s: four values.
    const runs = [_]u8{ 4, 1, 4, 0 };
    try checkCount(&runs, 1, 4);
    // The second run begins at value 2, and the runs end short of 5.
    try std.testing.expectError(error.CorruptPage, checkCount(&runs, 1, 2));
    try std.testing.expectError(error.CorruptPage, checkCount(&runs, 1, 5));
}

test "[unit] - [level runs]: a bit-packed final group may pad past the count" {
    // Width 1: one bit-packed group of eight values, 0b00000101.
    const group = [_]u8{ 3, 0x05 };
    try checkCount(&group, 1, 8);
    try checkCount(&group, 1, 6);
    try std.testing.expectError(error.CorruptPage, checkCount(&group, 1, 0));
    // Ten groups claimed (80 values) with one byte present: not padding.
    const short = [_]u8{ 21, 0x05 };
    try std.testing.expectError(error.CorruptPage, checkCount(&short, 1, 3));
    // Width 3, two groups: the second has one of its three bytes, so two of
    // its values are present, and ten values in all.
    const cut = [_]u8{ 5, 0x01, 0x02, 0x03, 0x04 };
    try checkCount(&cut, 3, 10);
    try std.testing.expectError(error.CorruptPage, checkCount(&cut, 3, 11));
}

test "[regression] - [level runs]: a final bit-packed run may pad past the count by whole groups" {
    // Width 1: one bit-packed run of 32 groups (256 values), of which the
    // first eight are the page's values; the rest is zero padding.
    var run: [33]u8 = @splat(0);
    run[0] = 0x41;
    try checkCount(&run, 1, 8);
    try checkCount(&run, 1, 256);
    try std.testing.expectError(error.CorruptPage, checkCount(&run, 1, 0));
    // Bytes of the run's groups that the count needs must be present.
    try std.testing.expectError(error.CorruptPage, checkCount(run[0..10], 1, 8));
    // A run after the count is covered is corrupt, even after padding.
    var followed: [35]u8 = @splat(0);
    followed[0] = 0x41;
    followed[33] = 0x02;
    try std.testing.expectError(error.CorruptPage, checkCount(&followed, 1, 8));
}

test "[failure] - [rle hybrid]: a bit-packed run without a group is corrupt" {
    // Width 1: a run of no groups, and then eight values of 1.
    const bytes = [_]u8{ 0x01, 0x10, 0x01 };
    var out: [8]u8 = undefined;
    for ([_]usize{ 0, 1 }) |from| {
        var decoder = try Decoder.init(bytes[from..], 1);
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
    // Width 4: a run of three groups, four bytes each, that hold the values 0 to 15 and on.
    const bytes = [_]u8{ 0x07, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc, 0xfe, 0x10, 0x32 };
    var out: [20]u8 = undefined;
    var whole = try Decoder.init(&bytes, 4);
    try whole.decode(u8, &out);
    for (out, 0..) |value, i| try std.testing.expectEqual(@as(u8, @intCast(i % 16)), value);
    // Without a byte of the third group the first two still count, but not without the second's last.
    var two = try Decoder.init(bytes[0..9], 4);
    try two.decode(u8, out[0..16]);
    var cut = try Decoder.init(bytes[0..8], 4);
    try std.testing.expectError(error.CorruptPage, cut.decode(u8, out[0..1]));
}

test "[failure] - [level runs]: values after a zero run header are corrupt" {
    // Width 1: a zero header ends the data, so the bit-packed run after it,
    // which holds 1, 0, 1, is never read.
    const bytes = [_]u8{ 0x00, 0x00, 0x03, 0x05 };
    try std.testing.expectError(error.CorruptPage, checkCount(&bytes, 1, 3));
    var decoder = try Decoder.init(&bytes, 1);
    var out: [3]u8 = undefined;
    try std.testing.expectError(error.CorruptPage, decoder.decode(u8, &out));
}

test "[edge] - [level runs]: zero bytes after the last value are padding" {
    // Width 1: eight values of 1, then three zero bytes. The zeros hold no
    // values and are never read, so the section counts eight values.
    const rle = [_]u8{ 0x10, 0x01, 0x00, 0x00, 0x00 };
    try checkCount(&rle, 1, 8);
    var rle_decoder = try Decoder.init(&rle, 1);
    var rle_out: [8]u8 = undefined;
    try rle_decoder.decode(u8, &rle_out);
    try std.testing.expectEqualSlices(u8, &@as([8]u8, @splat(1)), &rle_out);
    // A bit-packed group of 1, 0, 1, 0, 0, 0, 0, 0 with zero bytes after it.
    const group = [_]u8{ 0x03, 0x05, 0x00, 0x00 };
    try checkCount(&group, 1, 8);
    try checkCount(&group, 1, 3);
}

test "[property] - [rle hybrid]: decodeBitmap matches the value decoder" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var encoded: [64]u8 = undefined;
    var want: [200]u8 = undefined;
    var got: [32]u8 = undefined;
    for (0..500) |_| {
        // Random runs: RLE runs of 0 or 1, and bit-packed groups. An RLE run
        // holds at least one value, since a zero header ends the data.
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
        var reference = try Decoder.init(encoded[0..len], 1);
        try reference.decode(u8, want[0..values]);
        const start = random.uintAtMost(usize, 7);
        @memset(&got, 0);
        const ones = try decodeBitmap(encoded[0..len], values, &got, start);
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
            // Some inputs end right after the packed bytes, and others carry
            // bytes past them, which the wide loads may read.
            const slack = random.uintAtMost(usize, 16);
            const input = encoded[0 .. 1 + groups * width + slack];
            // Reference: one value at a time, by bit arithmetic.
            const values = groups * 8;
            const split = random.uintAtMost(usize, values);
            var d = try Decoder.init(input, @intCast(width));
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
    // Encodings.md: values 0..7 with bit width 3 pack MSB first as
    // 0x05 0x39 0x77.
    var out: [8]u8 = undefined;
    var decoder = try MsbDecoder.init(&.{ 0x05, 0x39, 0x77, 0xff }, 3);
    try decoder.decode(u8, &out);
    try std.testing.expectEqual(@as(usize, 24), decoder.bit_pos);
    try std.testing.expectEqualSlices(u8, &.{ 0, 1, 2, 3, 4, 5, 6, 7 }, &out);
    var short = try MsbDecoder.init(&.{ 0x05, 0x39 }, 3);
    try std.testing.expectError(error.CorruptPage, short.decode(u8, &out));
}
