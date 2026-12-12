//! Statistics of written chunks and pages: the sort order of each leaf, the
//! order keys that numeric bounds are kept as, and the running bounds of a page
//! or chunk.

const std = @import("std");

const loadBytes = @import("bits.zig").loadBytes;
const loadAs = @import("bits.zig").loadAs;
const metadata = @import("metadata.zig");
const short_key = @import("short_key.zig");
const utf8 = @import("utf8.zig");

/// Sort order that bounds use for one leaf. `ieee` is the IEEE 754 total order
/// of a FLOAT, DOUBLE, or FLOAT16 leaf. `none` writes null counts only.
pub const Order = enum { signed, unsigned, ieee, bytes, decimal_bytes, none };

pub const sign_bit: u64 = 1 << 63;

/// A stored bound: a span of `Writer.bound_bytes`. `exact` is false when the
/// bound was truncated.
pub const Bound = struct { start: usize = 0, len: usize = 0, exact: bool = true };

/// Running bounds of one page or column chunk. Numeric orders keep order keys
/// (see `totalKey` and `signedKey`); byte orders keep copies of the bounds.
pub const Bounds = struct {
    nulls: u64 = 0,
    nans: u64 = 0,
    /// Values with a bound: non-null and, for floats, not NaN.
    count: u64 = 0,
    lo: u64 = 0,
    hi: u64 = 0,
    /// Smallest and largest NaN keys, kept for a page or chunk whose non-null
    /// values are all NaN. Only set when `nans` is not zero.
    nan_lo: u64 = 0,
    nan_hi: u64 = 0,
    lo_bytes: std.ArrayList(u8) = .empty,
    hi_bytes: std.ArrayList(u8) = .empty,
    /// The first bytes of `lo_bytes` and `hi_bytes` as integers (see `leadingKey`),
    /// which settle most comparisons.
    lo_key: u128 = 0,
    hi_key: u128 = 0,

    pub fn reset(bounds: *Bounds) void {
        bounds.nulls = 0;
        bounds.nans = 0;
        bounds.count = 0;
        bounds.lo_bytes.clearRetainingCapacity();
        bounds.hi_bytes.clearRetainingCapacity();
    }

    pub fn deinit(bounds: *Bounds, allocator: std.mem.Allocator) void {
        bounds.lo_bytes.deinit(allocator);
        bounds.hi_bytes.deinit(allocator);
    }

    pub inline fn addKey(bounds: *Bounds, key: u64) void {
        if (bounds.count == 0) {
            bounds.lo = key;
            bounds.hi = key;
        } else {
            bounds.lo = @min(bounds.lo, key);
            bounds.hi = @max(bounds.hi, key);
        }
        bounds.count += 1;
    }

    /// Counts a NaN and keeps the order key of its bit pattern in the NaN range.
    pub inline fn addNan(bounds: *Bounds, key: u64) void {
        if (bounds.nans == 0) {
            bounds.nan_lo = key;
            bounds.nan_hi = key;
        } else {
            bounds.nan_lo = @min(bounds.nan_lo, key);
            bounds.nan_hi = @max(bounds.nan_hi, key);
        }
        bounds.nans += 1;
    }

    /// Adds the PLAIN bytes of INT32, INT64, FLOAT, or DOUBLE values that follow each
    /// other, in one pass over vectors of them.
    pub fn addRun(bounds: *Bounds, physical: metadata.PhysicalType, order: Order, bytes: []const u8) void {
        switch (physical) {
            .int32 => {
                const flip: u32 = if (order == .signed) 1 << 31 else 0;
                const run = integerRange(u32, bytes, flip) orelse return;
                // A signed key of 32 bits widens to the key of the same value in 64 bits.
                const signed = order == .signed;
                bounds.addRange(if (signed) signedKey(@as(i32, @bitCast(run.lo ^ flip))) else run.lo, if (signed) signedKey(@as(i32, @bitCast(run.hi ^ flip))) else run.hi, bytes.len / 4);
            },
            .int64 => {
                const run = integerRange(u64, bytes, if (order == .signed) sign_bit else 0) orelse return;
                bounds.addRange(run.lo, run.hi, bytes.len / 8);
            },
            .float => bounds.addFloats(u32, bytes),
            .double => bounds.addFloats(u64, bytes),
            else => unreachable,
        }
    }

    /// Adds `count` booleans, of which `ones` are true.
    pub fn addBooleans(bounds: *Bounds, ones: usize, count: usize) void {
        if (count > 0) bounds.addRange(@intFromBool(ones == count), @intFromBool(ones > 0), count);
    }

    fn addRange(bounds: *Bounds, lo: u64, hi: u64, count: u64) void {
        bounds.lo = if (bounds.count == 0) lo else @min(bounds.lo, lo);
        bounds.hi = if (bounds.count == 0) hi else @max(bounds.hi, hi);
        bounds.count += count;
    }

    fn addFloats(bounds: *Bounds, comptime Bits: type, bytes: []const u8) void {
        const run = floatRange(Bits, bytes);
        const total = bytes.len / @sizeOf(Bits);
        if (run.nans < total) bounds.addRange(run.lo, run.hi, total - run.nans);
        if (run.nans == 0) return;
        bounds.nan_lo = if (bounds.nans == 0) run.nan_lo else @min(bounds.nan_lo, run.nan_lo);
        bounds.nan_hi = if (bounds.nans == 0) run.nan_hi else @max(bounds.nan_hi, run.nan_hi);
        bounds.nans += run.nans;
    }

    pub fn addBytes(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, value: []const u8) error{OutOfMemory}!void {
        defer bounds.count += 1;
        const first = bounds.count == 0;
        const key = leadingKey(order, value);
        // Keys that differ order the values as the values themselves are ordered. Keys of
        // decimals do only when the values have one length.
        const keyed = !first and (order == .bytes or (value.len == bounds.lo_bytes.items.len and value.len == bounds.hi_bytes.items.len));
        if (keyed and key > bounds.lo_key and key < bounds.hi_key) return;
        if (first or (if (keyed and key != bounds.lo_key) key < bounds.lo_key else compareBytes(order, value, bounds.lo_bytes.items) == .lt)) {
            try bounds.setLow(allocator, order, value);
        }
        if (first or (if (keyed and key != bounds.hi_key) key > bounds.hi_key else compareBytes(order, value, bounds.hi_bytes.items) == .gt)) {
            try bounds.setHigh(allocator, order, value);
        }
    }

    /// `addBytes` for values of `width` bytes each, at most eight, that follow each other.
    pub fn addBytesRun(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, width: usize, values: []const u8) error{OutOfMemory}!void {
        if (values.len == 0) return;
        const flip: u64 = if (order == .decimal_bytes) sign_bit else 0;
        var lo: u64 = std.math.maxInt(u64);
        var hi: u64 = 0;
        var at: usize = 0;
        while (at < values.len) : (at += width) {
            // The value's first byte becomes the key's highest, as `leadingKey` has it.
            const key = @byteSwap(loadBytes(values, at, width)) ^ flip;
            lo = @min(lo, key);
            hi = @max(hi, key);
        }
        const count = bounds.count + values.len / width;
        for ([_]u64{ lo, hi }) |key| {
            var value: [8]u8 = undefined;
            std.mem.writeInt(u64, &value, key ^ flip, .big);
            try bounds.addBytes(allocator, order, value[0..width]);
        }
        bounds.count = count;
    }

    fn setLow(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, value: []const u8) error{OutOfMemory}!void {
        bounds.lo_bytes.clearRetainingCapacity();
        try bounds.lo_bytes.appendSlice(allocator, value);
        bounds.lo_key = leadingKey(order, value);
    }

    fn setHigh(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, value: []const u8) error{OutOfMemory}!void {
        bounds.hi_bytes.clearRetainingCapacity();
        try bounds.hi_bytes.appendSlice(allocator, value);
        bounds.hi_key = leadingKey(order, value);
    }

    /// Folds a finished page into a chunk's bounds.
    pub fn merge(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, page: *const Bounds) error{OutOfMemory}!void {
        bounds.nulls += page.nulls;
        if (page.nans > 0) {
            if (bounds.nans == 0) {
                bounds.nan_lo = page.nan_lo;
                bounds.nan_hi = page.nan_hi;
            } else {
                bounds.nan_lo = @min(bounds.nan_lo, page.nan_lo);
                bounds.nan_hi = @max(bounds.nan_hi, page.nan_hi);
            }
        }
        bounds.nans += page.nans;
        if (page.count == 0) return;
        switch (order) {
            .bytes, .decimal_bytes => {
                if (bounds.count == 0 or compareBytes(order, page.lo_bytes.items, bounds.lo_bytes.items) == .lt) {
                    try bounds.setLow(allocator, order, page.lo_bytes.items);
                }
                if (bounds.count == 0 or compareBytes(order, page.hi_bytes.items, bounds.hi_bytes.items) == .gt) {
                    try bounds.setHigh(allocator, order, page.hi_bytes.items);
                }
            },
            else => {
                if (bounds.count == 0) {
                    bounds.lo = page.lo;
                    bounds.hi = page.hi;
                } else {
                    bounds.lo = @min(bounds.lo, page.lo);
                    bounds.hi = @max(bounds.hi, page.hi);
                }
            },
        }
        bounds.count += page.count;
    }
};

/// The leading bytes of `value` as an integer (see `short_key.of`). A decimal's sign
/// bit is flipped, so that keys of one length order as the two's complement values do.
fn leadingKey(order: Order, value: []const u8) u128 {
    const key = short_key.of(value);
    return if (order == .decimal_bytes) key ^ (1 << 127) else key;
}

/// Bytes that one step of a run covers.
const run_step = 64;

/// The smallest and largest key of a run of little-endian integers, the key of a value
/// being its bits with `flip` changed. Null when the run is empty.
fn integerRange(comptime Bits: type, bytes: []const u8, flip: Bits) ?struct { lo: Bits, hi: Bits } {
    const width = @sizeOf(Bits);
    if (bytes.len < width) return null;
    const lanes = run_step / width;
    const Keys = @Vector(lanes, Bits);
    var lows: Keys = @splat(std.math.maxInt(Bits));
    var highs: Keys = @splat(0);
    var at: usize = 0;
    while (at + run_step <= bytes.len) : (at += run_step) {
        const keys = loadAs(Keys, bytes[at..][0..run_step]) ^ @as(Keys, @splat(flip));
        lows = @min(lows, keys);
        highs = @max(highs, keys);
    }
    var lo = @reduce(.Min, lows);
    var hi = @reduce(.Max, highs);
    while (at < bytes.len) : (at += width) {
        const key = std.mem.readInt(Bits, bytes[at..][0..width], .little) ^ flip;
        lo = @min(lo, key);
        hi = @max(hi, key);
    }
    return .{ .lo = lo, .hi = hi };
}

/// The smallest and largest total order key of a run of floats, for its NaNs and for its
/// other values apart, and the count of its NaNs. A range that holds nothing is not set.
fn floatRange(comptime Bits: type, bytes: []const u8) struct { lo: Bits, hi: Bits, nan_lo: Bits, nan_hi: Bits, nans: u64 } {
    const width = @sizeOf(Bits);
    const lanes = run_step / width;
    const Keys = @Vector(lanes, Bits);
    const max: Bits = std.math.maxInt(Bits);
    const sign: Bits = 1 << (@bitSizeOf(Bits) - 1);
    // The bits of infinity: a NaN has the same exponent and a larger fraction.
    const infinity: Bits = if (Bits == u32) 0x7f800000 else 0x7ff0000000000000;
    var lows: Keys = @splat(max);
    var highs: Keys = @splat(0);
    var nan_lows: Keys = @splat(max);
    var nan_highs: Keys = @splat(0);
    var nan_counts: Keys = @splat(0);
    var padded: [run_step]u8 = undefined;
    var at: usize = 0;
    while (at < bytes.len) : (at += run_step) {
        const rest = bytes[at..];
        // The last step repeats the run's last value, which changes no range.
        const step: *const [run_step]u8 = if (rest.len >= run_step) rest[0..run_step] else blk: {
            @memcpy(padded[0..rest.len], rest);
            var filled = rest.len;
            while (filled < run_step) : (filled += width) @memcpy(padded[filled..][0..width], rest[rest.len - width ..]);
            break :blk &padded;
        };
        const bits = loadAs(Keys, step);
        const negative = bits >= @as(Keys, @splat(sign));
        const keys = @select(Bits, negative, ~bits, bits | @as(Keys, @splat(sign)));
        const nan = (bits & @as(Keys, @splat(sign - 1))) > @as(Keys, @splat(infinity));
        lows = @min(lows, @select(Bits, nan, @as(Keys, @splat(max)), keys));
        highs = @max(highs, @select(Bits, nan, @as(Keys, @splat(0)), keys));
        nan_lows = @min(nan_lows, @select(Bits, nan, keys, @as(Keys, @splat(max))));
        nan_highs = @max(nan_highs, @select(Bits, nan, keys, @as(Keys, @splat(0))));
        const counted: Keys = if (rest.len >= run_step) @splat(1) else counted: {
            var ones: [lanes]Bits = @splat(0);
            @memset(ones[0 .. rest.len / width], 1);
            break :counted ones;
        };
        nan_counts += @select(Bits, nan, counted, @as(Keys, @splat(0)));
    }
    return .{ .lo = @reduce(.Min, lows), .hi = @reduce(.Max, highs), .nan_lo = @reduce(.Min, nan_lows), .nan_hi = @reduce(.Max, nan_highs), .nans = @reduce(.Add, nan_counts) };
}

/// The key of the minimum or maximum of a page or chunk: its smallest or
/// largest non-NaN key, or, when every value is NaN, its smallest or largest NaN key.
pub fn boundKey(bounds: *const Bounds, is_max: bool) u64 {
    if (bounds.count == 0) return if (is_max) bounds.nan_hi else bounds.nan_lo;
    return if (is_max) bounds.hi else bounds.lo;
}

/// A shorter bound in place of `value`, which has more than `limit` bytes: a prefix of at most
/// `limit` bytes, and for a maximum its last byte raised, which comes second. The bound of a
/// text is a text too: it ends between two characters, and the last one is raised to the next.
/// Null when no such bound exists. `raised` holds the second part.
pub fn shorten(value: []const u8, limit: usize, text: bool, is_max: bool, raised: *[4]u8) ?[2][]const u8 {
    var end = characterStart(value, limit, text);
    while (end > 0) {
        if (!is_max) return .{ value[0..end], &.{} };
        const last = characterStart(value, end - 1, text);
        if (raise(value[last..end], text, raised)) |next| return .{ value[0..last], next };
        end = last;
    }
    return null;
}

/// Where the byte at `index` begins, or in a text the character that it is a part of.
fn characterStart(value: []const u8, index: usize, text: bool) usize {
    var start = index;
    while (text and start > 0 and index - start < 3 and value[start] & 0xc0 == 0x80) start -= 1;
    return start;
}

/// The byte or the character that follows `last` and has its length, or null when there is none.
fn raise(last: []const u8, text: bool, buffer: *[4]u8) ?[]const u8 {
    const next = buffer[0..last.len];
    @memcpy(next, last);
    var i = last.len - 1;
    // The bytes of a character after its first count from 0x80 to 0xbf.
    while (i > 0 and next[i] == 0xbf) : (i -= 1) next[i] = 0x80;
    next[i] +%= 1;
    return if (if (text) utf8.isValid(next) else next[0] != 0) next else null;
}

/// Column statistics of one chunk, or of one page in the page index.
pub const ChunkStats = struct {
    nulls: u64,
    nans: u64,
    min: ?Bound,
    max: ?Bound,
};

/// Sort order of a leaf whose schema node carries no annotation or only the
/// physical type matters.
pub fn fieldOrder(physical: metadata.PhysicalType) Order {
    return switch (physical) {
        .boolean => .unsigned,
        .int32, .int64 => .signed,
        .float, .double => .ieee,
        .byte_array, .fixed_len_byte_array => .bytes,
        else => .none,
    };
}

/// Sort order of a leaf from its logical or converted type. An unknown annotation
/// falls back to the physical type.
pub fn leafOrder(node: metadata.SchemaNode, physical: metadata.PhysicalType) Order {
    const base = fieldOrder(physical);
    if (node.logical_type) |logical| return switch (logical) {
        .integer => |integer| integerOrder(integer.signed, physical),
        .decimal => decimalOrder(physical),
        .float16 => if (physical == .fixed_len_byte_array) .ieee else base,
        .unknown => .none,
        else => base,
    };
    if (node.converted_type) |converted| return switch (converted) {
        .uint_8, .uint_16, .uint_32, .uint_64 => integerOrder(false, physical),
        .int_8, .int_16, .int_32, .int_64 => integerOrder(true, physical),
        .decimal => decimalOrder(physical),
        .interval => .none,
        else => base,
    };
    return base;
}

pub fn integerOrder(signed: bool, physical: metadata.PhysicalType) Order {
    return switch (physical) {
        .int32, .int64 => if (signed) .signed else .unsigned,
        else => fieldOrder(physical),
    };
}

/// Decimals compare by value: as integers when stored as INT32 or INT64, and
/// as signed big-endian two's complement when stored as bytes.
pub fn decimalOrder(physical: metadata.PhysicalType) Order {
    return switch (physical) {
        .int32, .int64 => .signed,
        .byte_array, .fixed_len_byte_array => .decimal_bytes,
        else => .none,
    };
}

/// Maps a signed integer to an unsigned key with the same order.
pub fn signedKey(value: i64) u64 {
    return @as(u64, @bitCast(value)) ^ sign_bit;
}

/// The width in bits of a float leaf's value, or null for other types.
pub fn floatWidth(physical: metadata.PhysicalType) ?u7 {
    return switch (physical) {
        .float => 32,
        .double => 64,
        .fixed_len_byte_array => 16,
        else => null,
    };
}

/// The bits of a PLAIN-encoded float value of `physical`, zero-extended.
pub fn floatBits(physical: metadata.PhysicalType, bytes: []const u8) u64 {
    return switch (physical) {
        .float => std.mem.readInt(u32, bytes[0..4], .little),
        .double => std.mem.readInt(u64, bytes[0..8], .little),
        .fixed_len_byte_array => std.mem.readInt(u16, bytes[0..2], .little),
        else => unreachable,
    };
}

/// Whether the bits of a float of `width` bits are a NaN of any payload.
pub fn isNanBits(bits: u64, width: u7) bool {
    return switch (width) {
        16 => std.math.isNan(@as(f16, @bitCast(@as(u16, @truncate(bits))))),
        32 => std.math.isNan(@as(f32, @bitCast(@as(u32, @truncate(bits))))),
        else => std.math.isNan(@as(f64, @bitCast(bits))),
    };
}

/// Maps the bits of a float of `width` bits to an unsigned key in the IEEE 754
/// total order: -NaN < -Inf < ... < -0.0 < +0.0 < ... < +Inf < +NaN. Every bit
/// pattern has its own key, so -0.0 and +0.0 are distinct and a NaN keeps its payload order.
pub fn totalKey(bits: u64, width: u7) u64 {
    const sign = signBitOf(width);
    return if (bits & sign != 0) ~bits & (sign | (sign - 1)) else bits | sign;
}

/// Inverts `totalKey`.
pub fn totalBits(key: u64, width: u7) u64 {
    const sign = signBitOf(width);
    return if (key & sign != 0) key & ~sign else ~key & (sign | (sign - 1));
}

fn signBitOf(width: u7) u64 {
    return @as(u64, 1) << @intCast(width - 1);
}

/// Writes a bound of a numeric order in PLAIN encoding into `out`.
pub fn encodeKey(physical: metadata.PhysicalType, order: Order, key: u64, out: *[8]u8) []const u8 {
    switch (physical) {
        .boolean => {
            out[0] = @truncate(key);
            return out[0..1];
        },
        // The low 32 bits of a signed key are the bits of the value.
        .int32 => {
            std.mem.writeInt(u32, out[0..4], @truncate(key), .little);
            return out[0..4];
        },
        .int64 => {
            std.mem.writeInt(u64, out, if (order == .signed) key ^ sign_bit else key, .little);
            return out[0..8];
        },
        .float => {
            std.mem.writeInt(u32, out[0..4], @truncate(totalBits(key, 32)), .little);
            return out[0..4];
        },
        .double => {
            std.mem.writeInt(u64, out, totalBits(key, 64), .little);
            return out[0..8];
        },
        .fixed_len_byte_array => {
            std.mem.writeInt(u16, out[0..2], @truncate(totalBits(key, 16)), .little);
            return out[0..2];
        },
        else => unreachable,
    }
}

pub fn compareBytes(order: Order, a: []const u8, b: []const u8) std.math.Order {
    return switch (order) {
        .decimal_bytes => compareSignedBigEndian(a, b),
        else => std.mem.order(u8, a, b),
    };
}

/// Compares two's complement big-endian values of any length. The shorter
/// value is sign-extended, so the first byte compares as signed.
pub fn compareSignedBigEndian(a: []const u8, b: []const u8) std.math.Order {
    const n = @max(a.len, b.len);
    const pad_a = n - a.len;
    const pad_b = n - b.len;
    const fill_a: u8 = if (a.len > 0 and a[0] & 0x80 != 0) 0xff else 0;
    const fill_b: u8 = if (b.len > 0 and b[0] & 0x80 != 0) 0xff else 0;
    for (0..n) |i| {
        const x = if (i < pad_a) fill_a else a[i - pad_a];
        const y = if (i < pad_b) fill_b else b[i - pad_b];
        if (x != y) {
            if (i == 0) return std.math.order(@as(i8, @bitCast(x)), @as(i8, @bitCast(y)));
            return std.math.order(x, y);
        }
    }
    return .eq;
}

test "[edge] - [cut bounds]: a bound of text is cut between characters, and its last one is raised" {
    const cases = [_]struct { value: []const u8, limit: usize, min: ?[]const u8, max: ?[]const u8, text: bool = true }{
        // The limit falls inside a character, or behind it.
        .{ .value = "a\u{e9}x", .limit = 2, .min = "a", .max = "b" },
        .{ .value = "a\u{e9}x", .limit = 3, .min = "a\u{e9}", .max = "a\u{ea}" },
        .{ .value = "\u{6f3f}x", .limit = 3, .min = "\u{6f3f}", .max = "\u{6f40}" },
        // The next character is longer, or a surrogate, or there is none.
        .{ .value = "a\u{7ff}x", .limit = 3, .min = "a\u{7ff}", .max = "b" },
        .{ .value = "a\u{d7ff}x", .limit = 4, .min = "a\u{d7ff}", .max = "b" },
        .{ .value = "\u{10ffff}x", .limit = 4, .min = "\u{10ffff}", .max = null },
        .{ .value = "\x7fx", .limit = 1, .min = "\x7f", .max = null },
        // The first character is longer than the limit.
        .{ .value = "\u{6f22}\u{5b57}", .limit = 2, .min = null, .max = null },
        // Bytes are cut anywhere.
        .{ .value = "a\u{e9}x", .limit = 2, .min = "a\xc3", .max = "a\xc4", .text = false },
        .{ .value = "a\xff\xffx", .limit = 3, .min = "a\xff\xff", .max = "b", .text = false },
        .{ .value = "\xff\xffx", .limit = 2, .min = "\xff\xff", .max = null, .text = false },
    };
    for (cases) |case| for ([_]?[]const u8{ case.min, case.max }, [_]bool{ false, true }) |expected, is_max| {
        errdefer std.debug.print("{x} cut to {d}, max {}\n", .{ case.value, case.limit, is_max });
        var raised: [4]u8 = undefined;
        const parts = shorten(case.value, case.limit, case.text, is_max, &raised) orelse {
            try std.testing.expect(expected == null);
            continue;
        };
        const bound = try std.mem.concat(std.testing.allocator, u8, &parts);
        defer std.testing.allocator.free(bound);
        try std.testing.expectEqualStrings(expected orelse return error.TestUnexpectedResult, bound);
    };
}

test "[unit] - [decimal order]: compares two's complement values of different lengths" {
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0xff}, &.{0x00}));
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0xff}, &.{ 0x00, 0x00 }));
    try std.testing.expectEqual(std.math.Order.eq, compareSignedBigEndian(&.{0xff}, &.{ 0xff, 0xff }));
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0x7f}, &.{ 0x00, 0x80 }));
    try std.testing.expectEqual(std.math.Order.gt, compareSignedBigEndian(&.{ 0x00, 0x05 }, &.{ 0xff, 0xfb }));
    try std.testing.expectEqual(std.math.Order.eq, compareSignedBigEndian(&.{}, &.{0x00}));
}

test "[property] - [decimal order]: values compare as their numbers, however many bytes each has" {
    const numbers = [_]i32{ -40000, -32768, -300, -129, -128, -5, -1, 0, 1, 5, 127, 128, 255, 300, 32767, 40000 };
    for (numbers) |a| for (numbers) |b| {
        var wide_a: [4]u8 = undefined;
        var wide_b: [4]u8 = undefined;
        std.mem.writeInt(i32, &wide_a, a, .big);
        std.mem.writeInt(i32, &wide_b, b, .big);
        for ([_]u5{ 0, 1, 2, 3 }) |skip_a| for ([_]u5{ 0, 1, 2, 3 }) |skip_b| {
            // Only the lengths whose first bit is the number's sign.
            if (a << 8 * skip_a >> 8 * skip_a != a or b << 8 * skip_b >> 8 * skip_b != b) continue;
            try std.testing.expectEqual(std.math.order(a, b), compareSignedBigEndian(wide_a[skip_a..], wide_b[skip_b..]));
        };
    };
}

test "[unit] - [float order]: total keys follow IEEE 754 totalOrder, with -0.0 below +0.0" {
    const values = [_]f64{ -std.math.nan(f64), -std.math.inf(f64), -2.0, -0.5, -0.0, 0.0, 0.5, 2.0, std.math.inf(f64), std.math.nan(f64) };
    for (values[0 .. values.len - 1], values[1..]) |low, high| {
        try std.testing.expect(totalKey(@bitCast(low), 64) < totalKey(@bitCast(high), 64));
    }
    for (values) |value| try std.testing.expectEqual(@as(u64, @bitCast(value)), totalBits(totalKey(@bitCast(value), 64), 64));
    try std.testing.expect(totalKey(@as(u32, @bitCast(@as(f32, -0.0))), 32) < totalKey(@as(u32, @bitCast(@as(f32, 0.0))), 32));
    try std.testing.expect(totalKey(@as(u16, @bitCast(@as(f16, -0.0))), 16) < totalKey(@as(u16, @bitCast(@as(f16, 0.0))), 16));
}

test "[unit] - [float order]: keys round-trip through encodeKey at each float width" {
    var out: [8]u8 = undefined;
    const halves = [_]f16{ -std.math.inf(f16), -1.0, -0.0, 0.0, 0x1p-24, std.math.inf(f16) };
    for (halves) |value| {
        const bytes = encodeKey(.fixed_len_byte_array, .ieee, totalKey(@as(u16, @bitCast(value)), 16), &out);
        try std.testing.expectEqual(@as(u16, @bitCast(value)), std.mem.readInt(u16, bytes[0..2], .little));
    }
    const singles = [_]f32{ -std.math.inf(f32), -0.0, 0.0, 1.5 };
    for (singles) |value| {
        const bytes = encodeKey(.float, .ieee, totalKey(@as(u32, @bitCast(value)), 32), &out);
        try std.testing.expectEqual(@as(u32, @bitCast(value)), std.mem.readInt(u32, bytes[0..4], .little));
    }
    try std.testing.expect(isNanBits(@as(u16, @bitCast(std.math.nan(f16))), 16));
    try std.testing.expect(!isNanBits(@as(u64, @bitCast(-std.math.inf(f64))), 64));
}

/// Adds the values of `bytes` one at a time, as `addRun` must.
fn addEach(bounds: *Bounds, physical: metadata.PhysicalType, order: Order, bytes: []const u8) void {
    const width = physical.fixedWidth(0).?;
    var at: usize = 0;
    while (at < bytes.len) : (at += width) {
        const raw: u64 = if (width == 4) std.mem.readInt(u32, bytes[at..][0..4], .little) else std.mem.readInt(u64, bytes[at..][0..8], .little);
        if (floatWidth(physical)) |bits| {
            const key = totalKey(raw, bits);
            if (isNanBits(raw, bits)) bounds.addNan(key) else bounds.addKey(key);
        } else if (width == 4) {
            bounds.addKey(if (order == .signed) signedKey(@as(i32, @bitCast(@as(u32, @truncate(raw))))) else raw);
        } else bounds.addKey(if (order == .signed) raw ^ sign_bit else raw);
    }
}

test "[property] - [bounds]: a run of numbers has the bounds of its values added one by one" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    const Case = struct { physical: metadata.PhysicalType, order: Order };
    const cases = [_]Case{
        .{ .physical = .int32, .order = .signed }, .{ .physical = .int32, .order = .unsigned },
        .{ .physical = .int64, .order = .signed }, .{ .physical = .int64, .order = .unsigned },
        .{ .physical = .float, .order = .ieee },   .{ .physical = .double, .order = .ieee },
    };
    var bytes: [8 * 40]u8 = undefined;
    for (cases) |case| {
        const width = case.physical.fixedWidth(0).?;
        for (0..400) |round| {
            var run: Bounds = .{};
            var each: Bounds = .{};
            // Two runs in turn, the first often empty, of random bits, small numbers, and NaNs.
            for (0..2) |_| {
                const count = random.uintLessThan(usize, 40);
                const values = bytes[0 .. count * width];
                random.bytes(values);
                if (case.order == .ieee) for (0..count) |i| {
                    // The top bytes of a NaN, an infinity, or a zero, of either sign.
                    const top = values[(i + 1) * width - 2 ..][0..2];
                    switch (random.uintLessThan(u8, if (round % 4 == 0) 1 else 5)) {
                        0 => top.* = if (width == 4) .{ 0xc0, 0x7f } else .{ 0xf8, 0x7f },
                        1 => @memset(values[i * width ..][0..width], 0),
                        2 => {
                            @memset(values[i * width ..][0..width], 0);
                            top.* = if (width == 4) .{ 0x80, 0x7f } else .{ 0xf0, 0x7f };
                        },
                        else => {},
                    }
                    if (random.boolean()) top[1] ^= 0x80;
                };
                run.addRun(case.physical, case.order, values);
                addEach(&each, case.physical, case.order, values);
            }
            try std.testing.expectEqual(each.count, run.count);
            try std.testing.expectEqual(each.nans, run.nans);
            if (each.count > 0) try std.testing.expectEqual([2]u64{ each.lo, each.hi }, [2]u64{ run.lo, run.hi });
            if (each.nans > 0) try std.testing.expectEqual([2]u64{ each.nan_lo, each.nan_hi }, [2]u64{ run.nan_lo, run.nan_hi });
        }
    }
}

test "[property] - [bounds]: a run of short byte values has the bounds of its values added one by one" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    // Few distinct bytes make values that are equal or differ in their last byte common.
    const alphabet = [_]u8{ 0x00, 0x7f, 0x80, 0xff };
    for ([_]Order{ .bytes, .decimal_bytes }) |order| for (1..9) |width| for (0..60) |_| {
        var run: Bounds = .{};
        defer run.deinit(gpa);
        var each: Bounds = .{};
        defer each.deinit(gpa);
        for (0..2) |_| {
            var bytes: [8 * 12]u8 = undefined;
            const values = bytes[0 .. width * random.uintAtMost(usize, 12)];
            for (values) |*byte| byte.* = alphabet[random.uintLessThan(usize, alphabet.len)];
            try run.addBytesRun(gpa, order, width, values);
            var at: usize = 0;
            while (at < values.len) : (at += width) try each.addBytes(gpa, order, values[at..][0..width]);
        }
        try std.testing.expectEqual(each.count, run.count);
        try std.testing.expectEqualSlices(u8, each.lo_bytes.items, run.lo_bytes.items);
        try std.testing.expectEqualSlices(u8, each.hi_bytes.items, run.hi_bytes.items);
    };
}

test "[property] - [bounds]: byte bounds are the least and greatest values, whatever their leading bytes" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for ([_]Order{ .bytes, .decimal_bytes }) |order| for (0..250) |round| {
        var bounds: Bounds = .{};
        defer bounds.deinit(gpa);
        var values: [24][20]u8 = undefined;
        var lens: [24]usize = undefined;
        // Few distinct bytes and long shared starts make ties and prefixes common.
        const alphabet = [_]u8{ 0x00, 0x01, 0x7f, 0x80, 0xff };
        const shared = random.uintLessThan(usize, 19);
        const one_length = random.boolean();
        const length = random.uintLessThan(usize, 21);
        var lo: usize = 0;
        var hi: usize = 0;
        for (&values, &lens, 0..) |*value, *len, i| {
            for (value, 0..) |*byte, k| byte.* = if (k < shared and i > 0) values[0][k] else alphabet[random.uintLessThan(usize, if (round % 3 == 0) 2 else 5)];
            len.* = if (one_length) length else random.uintLessThan(usize, 21);
            try bounds.addBytes(gpa, order, value[0..len.*]);
            if (compareBytes(order, value[0..len.*], values[lo][0..lens[lo]]) == .lt) lo = i;
            if (compareBytes(order, value[0..len.*], values[hi][0..lens[hi]]) == .gt) hi = i;
        }
        try std.testing.expectEqualSlices(u8, values[lo][0..lens[lo]], bounds.lo_bytes.items);
        try std.testing.expectEqualSlices(u8, values[hi][0..lens[hi]], bounds.hi_bytes.items);
        try std.testing.expectEqual(@as(u64, values.len), bounds.count);
    };
}
