//! Decodes and encodes delta-packed integers and the lengths used by delta byte
//! arrays.
//!
//! A `Decoder` borrows its input and produces values in steps. Its state is
//! the header, the current miniblock, and a byte position, so a caller that
//! takes a page a batch at a time keeps one miniblock of decoder state.
//!
//! The differences of a 32-bit column wrap at 32 bits. DuckDB counts them in 64,
//! where one bit more is needed and nothing wraps. The decoder reads both.

const std = @import("std");
const bits = @import("../bits.zig");
const plain_encoding = @import("plain.zig");
const rle = @import("../rle.zig");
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
    /// The differences need more bits than the values have, so each sum has to be a value.
    mini_exact: bool = false,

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

    /// The value that a sum of differences stands for. A 32-bit one may come without a sign, as
    /// DuckDB counts the values of an unsigned column.
    fn valueOf(comptime T: type, sum: i64) Error!T {
        if (std.math.cast(T, sum)) |value| return value;
        if (T == i32) if (std.math.cast(u32, sum)) |value| return @bitCast(value);
        return error.CorruptPage;
    }

    /// `addUp` for differences that a writer counted in 64 bits.
    fn addUpExactly(d: *Decoder, out: []i32) Error!void {
        const src = d.src[d.mini_pos..];
        const width: usize = d.mini_width;
        const mask = if (width == 0) 0 else @as(u64, std.math.maxInt(u64)) >> @intCast(64 - width);
        for (out, d.mini_done..) |*slot, i| {
            d.previous +%= d.mini_delta +% if (width == 0) 0 else bits.load64(src, i * width) & mask;
            slot.* = try valueOf(i32, @bitCast(d.previous));
        }
    }

    /// Writes the values that the next `out.len` differences of the miniblock lead to.
    fn addUp(d: *Decoder, comptime T: type, out: []T) void {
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
        // Eight bytes hold any value of up to 57 bits that starts in the first of them. The
        // ends of the source are read with more care.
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

    /// Returns the bytes the stream occupies, through the last miniblock with
    /// values, without producing them. `T` bounds the miniblock widths as in
    /// `next`. An empty input occupies no bytes.
    pub fn skipAll(d: *Decoder, comptime T: type) Error!usize {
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
        // Any two 32-bit values differ by a number of 33 bits, and so do two such differences.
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

/// Failures of the encoders: scratch memory, and the sink.
pub const EncodeError = std.Io.Writer.Error || std.mem.Allocator.Error;

/// Values per block and per miniblock. A block holds four miniblocks, so
/// block and miniblock sizes meet the decoder's rules (multiples of 128, and
/// 32 values per miniblock).
const block_values = 128;
const mini_values = 32;
const minis_per_block = block_values / mini_values;

/// Writes `values` as one DELTA_BINARY_PACKED stream. `T` is i32 or i64.
/// Differences wrap at the width of `T`, and each block stores its smallest
/// difference, so the decoder's wrapping sums return the input exactly.
pub fn encodeBinaryPacked(comptime T: type, out: *std.Io.Writer, values: []const T) std.Io.Writer.Error!void {
    comptime std.debug.assert(T == i32 or T == i64);
    const U = @Int(.unsigned, @bitSizeOf(T));
    try putUleb(out, block_values);
    try putUleb(out, minis_per_block);
    try putUleb(out, values.len);
    try putZigzag(out, if (values.len == 0) 0 else values[0]);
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
        try putZigzag(out, least);
        for (residuals[0..count], deltas[0..count]) |*residual, delta| residual.* = @as(U, @bitCast(delta -% least));
        var widths: [minis_per_block]u8 = @splat(0);
        for (0..minis_per_block) |mini| {
            const from = mini * mini_values;
            if (from >= count) break;
            // The bit length of the OR of the residuals is the largest residual's.
            var high: u64 = 0;
            for (residuals[from..@min(from + mini_values, count)]) |residual| high |= residual;
            widths[mini] = rle.bitWidth(high);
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

/// Packs up to 32 residuals at `width` bits each, least significant bit first,
/// and zero-pads to 32 values, so the miniblock is 4 * width bytes.
fn packMini(out: *std.Io.Writer, residuals: []const u64, width: u8) std.Io.Writer.Error!void {
    var bytes: [8 * (mini_values + 1)]u8 = @splat(0);
    var at: usize = 0;
    // The bits that do not fill a word yet, fewer than 64.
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

/// Writes `count` PLAIN byte-array values (each a 4-byte length and its bytes)
/// as DELTA_LENGTH_BYTE_ARRAY: the lengths as DELTA_BINARY_PACKED, then the
/// bytes of the values in order.
pub fn encodeLengthByteArray(allocator: std.mem.Allocator, out: *std.Io.Writer, plain: []const u8, count: usize) EncodeError!void {
    const lengths = try allocator.alloc(i32, count);
    defer allocator.free(lengths);
    var at: usize = 0;
    for (lengths) |*length| length.* = @intCast(valueAt(plain, &at, null).len);
    try encodeBinaryPacked(i32, out, lengths);
    at = 0;
    for (0..count) |_| {
        const value = valueAt(plain, &at, null);
        plain_encoding.copyBytes(try out.writableSlice(value.len), value);
    }
}

/// Writes `count` PLAIN byte-array values as DELTA_BYTE_ARRAY: each value's
/// prefix shared with the previous value, as DELTA_BINARY_PACKED, then the
/// suffixes as DELTA_LENGTH_BYTE_ARRAY (lengths, then bytes).
pub fn encodeByteArray(allocator: std.mem.Allocator, out: *std.Io.Writer, plain: []const u8, count: usize) EncodeError!void {
    return encodeSharedPrefixes(allocator, out, plain, count, null);
}

/// Writes `count` PLAIN FIXED_LEN_BYTE_ARRAY values of `width` bytes each as
/// DELTA_BYTE_ARRAY, with the same layout as `encodeByteArray`.
pub fn encodeFixedByteArray(allocator: std.mem.Allocator, out: *std.Io.Writer, plain: []const u8, width: usize, count: usize) EncodeError!void {
    return encodeSharedPrefixes(allocator, out, plain, count, width);
}

/// Shared body of the DELTA_BYTE_ARRAY encoders. `width` is the byte width of
/// each value, or null when every value carries a 4-byte length.
fn encodeSharedPrefixes(allocator: std.mem.Allocator, out: *std.Io.Writer, plain: []const u8, count: usize, width: ?usize) EncodeError!void {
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
        plain_encoding.copyBytes(try out.writableSlice(suffix.len), suffix);
    }
}

/// The value at byte offset `at` of PLAIN values, and advances `at` past it.
/// Byte-array records carry a 4-byte length; fixed-width values are `width`
/// bytes. The writer produces the input itself, so each value is well formed.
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

const putUleb = thrift.writeUleb;

fn putZigzag(out: *std.Io.Writer, value: anytype) std.Io.Writer.Error!void {
    try thrift.writeZigzag(out, value);
}

test "[unit] - [delta encoder]: a block round-trips through the decoder" {
    const values = [_]i32{ 7, 7, 8, 10, 10, 3, -5, 2147483647, -2147483648, 0 };
    var buffer: [512]u8 = undefined;
    var out = std.Io.Writer.fixed(&buffer);
    try encodeBinaryPacked(i32, &out, &values);
    var decoded: [values.len]i32 = undefined;
    try std.testing.expectEqual(out.buffered().len, try decode(i32, out.buffered(), &decoded));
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
        _ = try decode(i64, out.buffered(), decoded[0..count]);
        try std.testing.expectEqualSlices(i64, values[0..count], decoded[0..count]);

        for (&narrow, values[0..narrow.len]) |*value, wide| value.* = @truncate(wide);
        var narrow_out = std.Io.Writer.fixed(&buffer);
        try encodeBinaryPacked(i32, &narrow_out, narrow[0..count]);
        var narrow_decoded: [400]i32 = undefined;
        _ = try decode(i32, narrow_out.buffered(), narrow_decoded[0..count]);
        try std.testing.expectEqualSlices(i32, narrow[0..count], narrow_decoded[0..count]);
    }
}

/// Builds PLAIN byte-array records for the tests: a 4-byte length, then bytes.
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
        // What follows the stream in the page is not part of it.
        random.bytes(buffer[end..][0..16]);
        for ([_]usize{ end, end + 1, end + 16 }) |length| {
            const src = try std.testing.allocator.dupe(u8, buffer[0..length]);
            defer std.testing.allocator.free(src);
            var decoder: Decoder = .init(src);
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
        // Of a signed or of an unsigned column, over all of its range or close together at its end.
        const spread = @as(i64, 1) << @intCast(1 + round % 32);
        for (&values) |*value| value.* = if (round % 2 == 0) random.intRangeLessThan(i64, 0, spread) - (1 << 31) else (1 << 32) - 1 - random.intRangeLessThan(i64, 0, spread);
        const count = random.intRangeAtMost(usize, 1, values.len);
        var out = std.Io.Writer.fixed(&buffer);
        try encodeBinaryPacked(i64, &out, values[0..count]);
        var decoder: Decoder = .init(out.buffered());
        var decoded: [values.len]i32 = undefined;
        const cut = random.uintAtMost(usize, count);
        try decoder.next(i32, decoded[0..cut]);
        try decoder.next(i32, decoded[cut..count]);
        for (values[0..count], decoded[0..count]) |value, bits_of| try std.testing.expectEqual(@as(i32, @truncate(value)), bits_of);
        var skipped: Decoder = .init(out.buffered());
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
        _ = try decode(i32, out.buffered(), &decoded);
        for (values, decoded) |value, bits_of| try std.testing.expectEqual(@as(i32, @truncate(value)), bits_of);
    }
    for ([_][3]i64{
        // The first value, a value among differences of 33 bits, and a difference of 34.
        .{ most + 1, 0, 0 },                .{ std.math.minInt(i32) - 1, 0, 0 },
        .{ most, 0, most + 1 },             .{ most, -1, most },
        .{ std.math.minInt(i32), most, 0 },
    }) |values| {
        var out = std.Io.Writer.fixed(&buffer);
        try encodeBinaryPacked(i64, &out, &values);
        try std.testing.expectError(error.CorruptPage, decode(i32, out.buffered(), &decoded));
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
    const used = try decode(i32, out.buffered(), &lengths);
    var at = used;
    for (strings, 0..) |text, i| {
        try std.testing.expectEqual(@as(i32, @intCast(text.len)), lengths[i]);
        try std.testing.expectEqualStrings(text, out.buffered()[at..][0..text.len]);
        at += text.len;
    }
    try std.testing.expectEqual(out.buffered().len, at);

    var prefix_out = std.Io.Writer.fixed(&buffer);
    try encodeByteArray(std.testing.allocator, &prefix_out, plain, strings.len);
    var prefixes: [strings.len]i32 = undefined;
    const prefix_used = try decode(i32, prefix_out.buffered(), &prefixes);
    var suffixes: [strings.len]i32 = undefined;
    const suffix_used = prefix_used + try decode(i32, prefix_out.buffered()[prefix_used..], &suffixes);
    try std.testing.expectEqualSlices(i32, &.{ 0, 5, 4, 0, 0, 3, 4 }, &prefixes);
    try std.testing.expectEqualSlices(i32, &.{ 5, 5, 1, 0, 6, 1, 0 }, &suffixes);
    try std.testing.expectEqualStrings("applesaucey" ++ "banana" ++ "d", prefix_out.buffered()[suffix_used..]);
}

test "[unit] - [delta encoder]: fixed-width values share prefixes and round-trip" {
    const values = [_][3]u8{ "app".*, "ape".*, "ape".*, "zzz".* };
    var buffer: [128]u8 = undefined;
    var out = std.Io.Writer.fixed(&buffer);
    try encodeFixedByteArray(std.testing.allocator, &out, std.mem.sliceAsBytes(&values), 3, values.len);
    var prefixes: [values.len]i32 = undefined;
    const prefix_used = try decode(i32, out.buffered(), &prefixes);
    var suffixes: [values.len]i32 = undefined;
    const suffix_used = prefix_used + try decode(i32, out.buffered()[prefix_used..], &suffixes);
    try std.testing.expectEqualSlices(i32, &.{ 0, 2, 3, 0 }, &prefixes);
    try std.testing.expectEqualSlices(i32, &.{ 3, 1, 0, 3 }, &suffixes);
    try std.testing.expectEqualStrings("appezzz", out.buffered()[suffix_used..]);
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

test "[failure] - [delta integers]: a header whose blocks do not divide into miniblocks of 32 is corrupt" {
    var out: [1]i64 = undefined;
    // The size of a block and the number of miniblocks in it.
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
        // One value, 7 as a zigzag number, needs no block after the header.
        for ([_]u64{ case.block, case.minis, 1, 14 }) |number| try header.writeUleb128(number);
        const result = decode(i64, header.buffered(), &out);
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
