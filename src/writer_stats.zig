//! Statistics of written chunks and pages: the sort order of each leaf, the
//! order keys that numeric bounds are kept as, and the running bounds of a page
//! or chunk.

const std = @import("std");

const metadata = @import("metadata.zig");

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

    pub fn addBytes(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, value: []const u8) error{OutOfMemory}!void {
        if (bounds.count == 0 or compareBytes(order, value, bounds.lo_bytes.items) == .lt) {
            bounds.lo_bytes.clearRetainingCapacity();
            try bounds.lo_bytes.appendSlice(allocator, value);
        }
        if (bounds.count == 0 or compareBytes(order, value, bounds.hi_bytes.items) == .gt) {
            bounds.hi_bytes.clearRetainingCapacity();
            try bounds.hi_bytes.appendSlice(allocator, value);
        }
        bounds.count += 1;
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
                    bounds.lo_bytes.clearRetainingCapacity();
                    try bounds.lo_bytes.appendSlice(allocator, page.lo_bytes.items);
                }
                if (bounds.count == 0 or compareBytes(order, page.hi_bytes.items, bounds.hi_bytes.items) == .gt) {
                    bounds.hi_bytes.clearRetainingCapacity();
                    try bounds.hi_bytes.appendSlice(allocator, page.hi_bytes.items);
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

/// The key of the minimum or maximum of a page or chunk: its smallest or
/// largest non-NaN key, or, when every value is NaN, its smallest or largest NaN key.
pub fn boundKey(bounds: *const Bounds, is_max: bool) u64 {
    if (bounds.count == 0) return if (is_max) bounds.nan_hi else bounds.nan_lo;
    return if (is_max) bounds.hi else bounds.lo;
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

test "[unit] - [decimal order]: compares two's complement values of different lengths" {
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0xff}, &.{0x00}));
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0xff}, &.{ 0x00, 0x00 }));
    try std.testing.expectEqual(std.math.Order.eq, compareSignedBigEndian(&.{0xff}, &.{ 0xff, 0xff }));
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0x7f}, &.{ 0x00, 0x80 }));
    try std.testing.expectEqual(std.math.Order.gt, compareSignedBigEndian(&.{ 0x00, 0x05 }, &.{ 0xff, 0xfb }));
    try std.testing.expectEqual(std.math.Order.eq, compareSignedBigEndian(&.{}, &.{0x00}));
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
