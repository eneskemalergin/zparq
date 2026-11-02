//! Decodes Parquet's RLE/bit-packed hybrid encoding, used for repetition and
//! definition levels, dictionary indices, and RLE booleans, and the
//! deprecated `BIT_PACKED` level encoding.
//!
//! A decoder borrows its input. Run headers are checked against the bytes
//! that remain; asking for more values than the input holds returns
//! `error.CorruptPage`.

const std = @import("std");

const bits = @import("bits.zig");

pub const Error = error{CorruptPage};

pub const MAX_BIT_WIDTH = 32;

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
    /// Bit offset where the current bit-packed run's values start.
    run_start_bit: usize = 0,

    pub fn init(bytes: []const u8, bit_width: u8) Error!Decoder {
        if (bit_width > MAX_BIT_WIDTH) return error.CorruptPage;
        return .{ .bytes = bytes, .bit_width = @intCast(bit_width) };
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
                @memset(dest, @truncate(d.rle_value));
            }
            d.run_left -= n;
            filled += n;
        }
    }

    /// Skips `count` values.
    pub fn skip(d: *Decoder, count: usize) Error!void {
        var left = count;
        while (left > 0) {
            if (d.run_left == 0) try d.nextRun();
            const n: usize = @intCast(@min(d.run_left, left));
            if (d.bit_packed) d.bit_pos += n * d.bit_width;
            d.run_left -= n;
            left -= n;
        }
    }

    fn nextRun(d: *Decoder) Error!void {
        const header = try readUleb32(d.bytes, &d.pos);
        const count: u64 = header >> 1;
        if (header & 1 == 1) {
            // `count` groups of 8 values. A writer may stop the final group's
            // bytes early; only the values whose bits are present decode.
            const bytes: usize = @intCast(@min(count * d.bit_width, d.bytes.len - d.pos));
            const values = if (d.bit_width == 0) count * 8 else @min(count * 8, @as(u64, bytes) * 8 / d.bit_width);
            d.bit_packed = true;
            d.bit_pos = d.pos * 8;
            d.run_start_bit = d.bit_pos;
            d.pos += bytes;
            d.run_left = values;
        } else {
            const value_bytes = (@as(usize, d.bit_width) + 7) / 8;
            if (value_bytes > d.bytes.len - d.pos) return error.CorruptPage;
            var value: u32 = 0;
            for (d.bytes[d.pos..][0..value_bytes], 0..) |byte, i| value |= @as(u32, byte) << @intCast(i * 8);
            d.pos += value_bytes;
            d.bit_packed = false;
            d.rle_value = value;
            d.run_left = count;
        }
    }

    /// Decodes `dest.len` values of the current bit-packed run. Whole groups
    /// of 8 values that start on a group boundary decode with one load per
    /// group; the rest decode one at a time.
    fn readPackedRun(d: *Decoder, comptime T: type, dest: []T) void {
        if (d.bit_width == 0) return @memset(dest, 0);
        var i: usize = 0;
        const group_bits = @as(usize, d.bit_width) * 8;
        while (i < dest.len and (d.bit_pos - d.runStartBits()) % group_bits != 0) : (i += 1) {
            dest[i] = @truncate(d.readPacked());
        }
        switch (d.bit_width) {
            inline 1...MAX_BIT_WIDTH => |width| {
                while (dest.len - i >= 8) : (i += 8) {
                    const byte = d.bit_pos >> 3;
                    // The run holds these 8 values, so their `width` bytes
                    // are inside the input.
                    const group = d.bytes[byte..][0..width];
                    unpack8(width, T, group, dest[i..][0..8]);
                    d.bit_pos += group_bits;
                }
            },
            else => unreachable,
        }
        while (i < dest.len) : (i += 1) dest[i] = @truncate(d.readPacked());
    }

    fn runStartBits(d: *const Decoder) usize {
        // A bit-packed run starts on a byte boundary, and its groups are
        // `bit_width` bytes long, so group boundaries are multiples of
        // `8 * bit_width` bits from any earlier group boundary of the run.
        // Byte 0 of the input is such a boundary only for runs whose start
        // has the same remainder; track the start explicitly instead.
        return d.run_start_bit;
    }

    fn readPacked(d: *Decoder) u32 {
        if (d.bit_width == 0) return 0;
        const first = d.bit_pos >> 3;
        const shift: u6 = @intCast(d.bit_pos & 7);
        // nextRun limited the run to whole values inside `bytes`, so the
        // value's bits end inside the input; only the load may run short.
        var word: u64 = 0;
        const end = @min(first + 8, d.bytes.len);
        for (d.bytes[first..end], 0..) |byte, i| word |= @as(u64, byte) << @intCast(i * 8);
        d.bit_pos += d.bit_width;
        const mask = (@as(u64, 1) << d.bit_width) - 1;
        return @intCast((word >> shift) & mask);
    }
};

/// Unpacks 8 values of `width` bits, packed LSB first in `width` bytes.
fn unpack8(comptime width: comptime_int, comptime T: type, group: *const [width]u8, out: *[8]T) void {
    const Word = @Int(.unsigned, width * 8);
    const word = std.mem.readInt(Word, group, .little);
    const mask: Word = (@as(Word, 1) << width) - 1;
    inline for (0..8) |j| out[j] = @truncate((word >> (j * width)) & mask);
}

/// Decodes `count` 1-bit values, such as the definition levels of a column
/// whose maximum level is 1, into `out` starting at bit `start`, and returns
/// how many are 1. A run value above 1 returns `error.CorruptPage`.
pub fn decodeBitmap(bytes: []const u8, count: usize, out: []u8, start: usize) Error!usize {
    var d = try Decoder.init(bytes, 1);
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
            if (d.rle_value > 1) return error.CorruptPage;
            bits.fill(out, start + done, n, d.rle_value == 1);
            if (d.rle_value == 1) ones += n;
        }
        d.run_left -= n;
        done += n;
    }
    return ones;
}

/// Decodes `out.len` values of the deprecated `BIT_PACKED` encoding, which
/// packs values from the most significant bit of each byte, and returns the
/// number of bytes consumed.
pub fn decodeBitPackedMsb(comptime T: type, bytes: []const u8, bit_width: u8, out: []T) Error!usize {
    if (bit_width > MAX_BIT_WIDTH) return error.CorruptPage;
    const total_bits = std.math.mul(usize, out.len, bit_width) catch return error.CorruptPage;
    const len = (total_bits + 7) / 8;
    if (len > bytes.len) return error.CorruptPage;
    var bit: usize = 0;
    for (out) |*slot| {
        var value: u32 = 0;
        for (0..bit_width) |_| {
            const byte = bytes[bit >> 3];
            const b: u1 = @truncate(byte >> @intCast(7 - (bit & 7)));
            value = (value << 1) | b;
            bit += 1;
        }
        slot.* = @truncate(value);
    }
    return len;
}

/// Returns the number of bits needed to store `max_value`.
pub fn bitWidth(max_value: u64) u8 {
    return @intCast(64 - @clz(max_value));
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

test "[edge] - [rle hybrid]: bit width 0 decodes zeros from both run kinds" {
    var d = try Decoder.init(&.{ 0x08, 0x03 }, 0);
    var out: [12]u32 = undefined;
    try d.decode(u32, &out);
    try std.testing.expectEqualSlices(u32, &([_]u32{0} ** 12), &out);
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

test "[property] - [rle hybrid]: decodeBitmap matches the value decoder" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    const random = prng.random();
    var encoded: [64]u8 = undefined;
    var want: [200]u8 = undefined;
    var got: [32]u8 = undefined;
    for (0..500) |_| {
        // Random runs: RLE runs of 0 or 1, and bit-packed groups.
        var len: usize = 0;
        var values: usize = 0;
        while (len < 56 and values < 180) {
            if (random.boolean()) {
                const run = random.uintAtMost(u8, 20);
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
            try std.testing.expectEqual(value == 1, bits.get(&got, start + i));
            expected_ones += value;
        }
        try std.testing.expectEqual(expected_ones, ones);
    }
}

test "[property] - [rle hybrid]: grouped unpacking matches one-at-a-time decoding" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    const random = prng.random();
    var encoded: [1 + 40 * 32]u8 = undefined;
    var fast: [320]u32 = undefined;
    for (1..MAX_BIT_WIDTH + 1) |width| {
        for (0..20) |_| {
            const groups = random.intRangeAtMost(usize, 1, 40);
            encoded[0] = @intCast(((groups << 1) | 1) & 0x7f);
            if (groups << 1 | 1 > 0x7f) continue;
            random.bytes(encoded[1..][0 .. groups * width]);
            const input = encoded[0 .. 1 + groups * width];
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
    const used = try decodeBitPackedMsb(u8, &.{ 0x05, 0x39, 0x77, 0xff }, 3, &out);
    try std.testing.expectEqual(@as(usize, 3), used);
    try std.testing.expectEqualSlices(u8, &.{ 0, 1, 2, 3, 4, 5, 6, 7 }, &out);
    try std.testing.expectError(error.CorruptPage, decodeBitPackedMsb(u8, &.{ 0x05, 0x39 }, 3, &out));
}
