//! Decodes delta-packed integers and the lengths used by delta byte arrays.
//!
//! A `Decoder` borrows its input and produces values in steps. Its state is
//! the header, the current miniblock, and a byte position, so a caller that
//! takes a page a batch at a time keeps one miniblock of decoder state.

const std = @import("std");
const thrift = @import("../thrift.zig");

pub const Error = error{CorruptPage};

pub const Decoder = struct {
    src: []const u8,
    /// Bytes consumed through the last miniblock that has values to produce.
    pos: usize = 0,
    started: bool = false,
    /// Values in the stream, from the header.
    count: usize = 0,
    /// Values produced so far, the first included.
    decoded: usize = 0,
    minis: usize = 0,
    per_mini: usize = 0,
    first: i64 = 0,
    /// The last value, wrapping at 64 bits. Output truncates it to the type.
    previous: u64 = 0,
    min_delta: i64 = 0,
    /// Bit widths of the current block's miniblocks.
    widths: []const u8 = &.{},
    /// Next miniblock of the current block.
    mini_index: usize = 0,
    /// Current miniblock: data offset in `src`, bit width, values in it,
    /// values produced from it, and its delta as the 64-bit wrapping value.
    mini_pos: usize = 0,
    mini_width: u8 = 0,
    mini_len: usize = 0,
    mini_done: usize = 0,
    mini_delta: u64 = 0,

    pub fn init(src: []const u8) Decoder {
        return .{ .src = src };
    }

    /// Reads the header and the first value. Idempotent.
    fn start(d: *Decoder) Error!void {
        if (d.started) return;
        var reader = thrift.Reader.init(d.src);
        const block = reader.readVarint() catch return error.CorruptPage;
        const minis = reader.readVarint() catch return error.CorruptPage;
        const count = reader.readVarint() catch return error.CorruptPage;
        if (block == 0 or block > std.math.maxInt(u32) or block % 128 != 0 or minis == 0 or minis > block or block % minis != 0 or (block / minis) % 32 != 0) return error.CorruptPage;
        d.first = reader.readI64() catch return error.CorruptPage;
        d.count = std.math.cast(usize, count) orelse return error.CorruptPage;
        d.minis = std.math.cast(usize, minis) orelse return error.CorruptPage;
        d.per_mini = std.math.cast(usize, block / minis) orelse return error.CorruptPage;
        d.pos = reader.pos;
        d.mini_index = d.minis;
        d.started = true;
    }

    /// Produces the next `out.len` values. Asking for more values than the
    /// header declares returns `error.CorruptPage`.
    pub fn next(d: *Decoder, comptime T: type, out: []T) Error!void {
        if (out.len == 0) return;
        try d.start();
        if (out.len > d.count - d.decoded) return error.CorruptPage;
        var filled: usize = 0;
        if (d.decoded == 0) {
            out[0] = std.math.cast(T, d.first) orelse return error.CorruptPage;
            d.previous = @bitCast(@as(i64, out[0]));
            filled = 1;
            d.decoded = 1;
        }
        const U = @Int(.unsigned, @bitSizeOf(T));
        while (filled < out.len) {
            if (d.mini_done == d.mini_len) try d.nextMini(T);
            const take = @min(d.mini_len - d.mini_done, out.len - filled);
            for (0..take) |j| {
                const value = readBits(d.src[d.mini_pos..], (d.mini_done + j) * @as(usize, d.mini_width), d.mini_width);
                d.previous +%= d.mini_delta +% value;
                out[filled + j] = @bitCast(@as(U, @truncate(d.previous)));
            }
            d.mini_done += take;
            filled += take;
            d.decoded += take;
        }
    }

    /// Returns the bytes the stream occupies, through the last miniblock with
    /// values, without producing them. `T` bounds the miniblock widths as in
    /// `next`. An empty input occupies no bytes.
    pub fn skipAll(d: *Decoder, comptime T: type) Error!usize {
        if (d.src.len == 0) return 0;
        try d.start();
        _ = std.math.cast(T, d.first) orelse return error.CorruptPage;
        if (d.decoded == 0 and d.count > 0) d.decoded = 1;
        while (d.decoded < d.count) {
            if (d.mini_done == d.mini_len) try d.nextMini(T);
            const take = @min(d.mini_len - d.mini_done, d.count - d.decoded);
            d.mini_done += take;
            d.decoded += take;
        }
        return d.pos;
    }

    /// Checks that the decoder has produced every value its header declares.
    /// An input that was never read needs no check.
    pub fn finish(d: *Decoder) Error!void {
        if (d.src.len == 0) return;
        try d.start();
        if (d.decoded != d.count) return error.CorruptPage;
    }

    /// Starts the next miniblock, reading a block header when the current
    /// block has no miniblocks left. Only called while values remain.
    fn nextMini(d: *Decoder, comptime T: type) Error!void {
        const remaining = d.count - d.decoded;
        if (d.mini_index == d.minis) {
            var reader = thrift.Reader.init(d.src);
            reader.pos = d.pos;
            d.min_delta = reader.readI64() catch return error.CorruptPage;
            if (d.minis > reader.remaining()) return error.CorruptPage;
            d.widths = d.src[reader.pos..][0..d.minis];
            reader.pos += d.minis;
            d.pos = reader.pos;
            d.mini_index = 0;
        }
        const width = d.widths[d.mini_index];
        d.mini_index += 1;
        if (width > @bitSizeOf(T)) return error.CorruptPage;
        const length = (d.per_mini / 8) * width;
        if (length > d.src.len - d.pos) return error.CorruptPage;
        const delta = std.math.cast(T, d.min_delta) orelse return error.CorruptPage;
        d.mini_delta = @bitCast(@as(i64, delta));
        d.mini_pos = d.pos;
        d.mini_width = width;
        d.pos += length;
        d.mini_len = @min(d.per_mini, remaining);
        d.mini_done = 0;
    }
};

/// Writes exactly out.len values and returns the encoded byte count, including
/// the final used miniblock's padding. Arithmetic wraps at the physical width.
pub fn decode(comptime T: type, src: []const u8, out: []T) Error!usize {
    if (out.len == 0 and src.len == 0) return 0;
    var d: Decoder = .init(src);
    try d.start();
    if (d.count != out.len) return error.CorruptPage;
    try d.next(T, out);
    return d.pos;
}

/// Reads `width` bits starting at bit `bit` of `src`, least significant first.
fn readBits(src: []const u8, bit: usize, width: u8) u64 {
    var value: u64 = 0;
    var got: u8 = 0;
    var at = bit;
    while (got < width) {
        const shift: u3 = @intCast(at & 7);
        const take: u8 = @min(8 - @as(u8, shift), width - got);
        const mask: u16 = (@as(u16, 1) << @intCast(take)) - 1;
        const chunk: u64 = (@as(u16, src[at >> 3]) >> shift) & mask;
        value |= chunk << @intCast(got);
        got += take;
        at += take;
    }
    return value;
}

test "[edge] - [delta integers]: wraps physical values and rejects truncated miniblocks" {
    // 128-value blocks, four 32-value miniblocks, three values starting at 1.
    const encoded = [_]u8{ 0x80, 1, 4, 3, 2, 2, 0, 0xff, 0xff, 0xff };
    var values: [3]i32 = undefined;
    try std.testing.expectEqual(encoded.len, try decode(i32, &encoded, &values));
    try std.testing.expectEqualSlices(i32, &.{ 1, 2, 3 }, &values);
    for (0..encoded.len) |end| try std.testing.expectError(error.CorruptPage, decode(i32, encoded[0..end], &values));
    const wrapping = [_]u8{ 0x80, 1, 4, 2, 0xfe, 0xff, 0xff, 0xff, 0x0f, 2, 0, 0, 0, 0 };
    var pair: [2]i32 = undefined;
    _ = try decode(i32, &wrapping, &pair);
    try std.testing.expectEqualSlices(i32, &.{ std.math.maxInt(i32), std.math.minInt(i32) }, &pair);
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
        try std.testing.expectEqual(len, try decode(i32, encoded[0..len], whole[0..count]));
        try std.testing.expectEqualSlices(i32, expected[0..count], whole[0..count]);

        var stepped: Decoder = .init(encoded[0..len]);
        const cut = random.uintAtMost(usize, count);
        var split: [97]i32 = undefined;
        try stepped.next(i32, split[0..cut]);
        try stepped.next(i32, split[cut..count]);
        try std.testing.expectEqualSlices(i32, expected[0..count], split[0..count]);
        try stepped.finish();

        var skipped: Decoder = .init(encoded[0..len]);
        try std.testing.expectEqual(len, try skipped.skipAll(i32));
        try skipped.finish();
    }
}

/// Encodes `count` values as one block of four miniblocks at `width` bits.
/// Holds `offsets` (count - 1 values, each added to `min_delta`); a miniblock
/// is written only when it holds values. Returns the encoded length.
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
