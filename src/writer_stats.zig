//! Statistics of written chunks and pages: the sort order of each leaf, the
//! order keys that numeric bounds are kept as, and the running bounds of a page
//! or chunk.

const std = @import("std");

const metadata = @import("metadata.zig");

/// Sort order that bounds use for one leaf. `none` writes null counts only.
pub const Order = enum { signed, unsigned, float, float16, bytes, decimal_bytes, none };

pub const sign_bit: u64 = 1 << 63;

/// A stored bound: a span of `Writer.bound_bytes`. `exact` is false when the
/// bound was truncated.
pub const Bound = struct { start: usize = 0, len: usize = 0, exact: bool = true };

/// Running bounds of one page or column chunk. Numeric orders keep order keys
/// (see `floatKey` and `signedKey`); byte orders keep copies of the bounds.
pub const Bounds = struct {
    nulls: u64 = 0,
    nans: u64 = 0,
    /// Values with a bound: non-null and, for floats, not NaN.
    count: u64 = 0,
    lo: u64 = 0,
    hi: u64 = 0,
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
        .float, .double => .float,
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
        .float16 => if (physical == .fixed_len_byte_array) .float16 else base,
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

/// Maps a non-NaN float to an unsigned key with the float order. -0.0 and +0.0
/// share one key, so `floatFromKey` applies the zero rule of the bound.
pub fn floatKey(value: f64) u64 {
    if (value == 0) return sign_bit;
    const raw: u64 = @bitCast(value);
    return if (raw & sign_bit != 0) ~raw else raw | sign_bit;
}

/// Inverts `floatKey`. A zero bound is -0.0 when it is a minimum and +0.0
/// when it is a maximum, as the format requires.
pub fn floatFromKey(key: u64, is_max: bool) f64 {
    const raw = if (key & sign_bit != 0) key & ~sign_bit else ~key;
    const value: f64 = @bitCast(raw);
    if (value == 0) return if (is_max) 0.0 else -0.0;
    return value;
}

/// Writes a bound of a numeric order in PLAIN encoding into `out`.
pub fn encodeKey(physical: metadata.PhysicalType, order: Order, key: u64, is_max: bool, out: *[8]u8) []const u8 {
    switch (physical) {
        // The low 32 bits of a signed key are the bits of the value.
        .boolean => {
            out[0] = @truncate(key);
            return out[0..1];
        },
        .int32 => {
            std.mem.writeInt(u32, out[0..4], @truncate(key), .little);
            return out[0..4];
        },
        .int64 => {
            std.mem.writeInt(u64, out, if (order == .signed) key ^ sign_bit else key, .little);
            return out[0..8];
        },
        .float => {
            const value: f32 = @floatCast(floatFromKey(key, is_max));
            std.mem.writeInt(u32, out[0..4], @bitCast(value), .little);
            return out[0..4];
        },
        .double => {
            std.mem.writeInt(u64, out, @bitCast(floatFromKey(key, is_max)), .little);
            return out[0..8];
        },
        .fixed_len_byte_array => {
            const value: f16 = @floatCast(floatFromKey(key, is_max));
            std.mem.writeInt(u16, out[0..2], @bitCast(value), .little);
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

test "[edge] - [float16 order]: half-precision keys follow the float order and a zero bound keeps its sign" {
    const values = [_]f16{ -std.math.inf(f16), -65504.0, -1.0, -0x1p-24, 0.0, 0x1p-24, 1.0, 65504.0, std.math.inf(f16) };
    for (values[0 .. values.len - 1], values[1..]) |low, high| try std.testing.expect(floatKey(low) < floatKey(high));
    try std.testing.expectEqual(floatKey(-0.0), floatKey(0.0));
    var out: [8]u8 = undefined;
    for (values) |value| {
        if (value == 0) continue;
        const bytes = encodeKey(.fixed_len_byte_array, .float16, floatKey(value), false, &out);
        try std.testing.expectEqual(@as(u16, @bitCast(value)), std.mem.readInt(u16, bytes[0..2], .little));
    }
    // A minimum of zero is -0.0 and a maximum of zero is +0.0.
    const low_zero = encodeKey(.fixed_len_byte_array, .float16, floatKey(0.0), false, &out);
    try std.testing.expectEqual(@as(u16, 0x8000), std.mem.readInt(u16, low_zero[0..2], .little));
    const high_zero = encodeKey(.fixed_len_byte_array, .float16, floatKey(-0.0), true, &out);
    try std.testing.expectEqual(@as(u16, 0x0000), std.mem.readInt(u16, high_zero[0..2], .little));
}

test "[unit] - [decimal order]: compares two's complement values of different lengths" {
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0xff}, &.{0x00}));
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0xff}, &.{ 0x00, 0x00 }));
    try std.testing.expectEqual(std.math.Order.eq, compareSignedBigEndian(&.{0xff}, &.{ 0xff, 0xff }));
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0x7f}, &.{ 0x00, 0x80 }));
    try std.testing.expectEqual(std.math.Order.gt, compareSignedBigEndian(&.{ 0x00, 0x05 }, &.{ 0xff, 0xfb }));
    try std.testing.expectEqual(std.math.Order.eq, compareSignedBigEndian(&.{}, &.{0x00}));
}

test "[unit] - [float order]: keys follow the float order with -0.0 and +0.0 equal" {
    const values = [_]f64{ -std.math.inf(f64), -2.0, -0.5, 0.0, 0.5, 2.0, std.math.inf(f64) };
    for (values[0 .. values.len - 1], values[1..]) |low, high| try std.testing.expect(floatKey(low) < floatKey(high));
    try std.testing.expectEqual(floatKey(-0.0), floatKey(0.0));
    try std.testing.expect(std.math.signbit(floatFromKey(floatKey(0.0), false)));
    try std.testing.expect(!std.math.signbit(floatFromKey(floatKey(0.0), true)));
    try std.testing.expectEqual(@as(f64, -2.0), floatFromKey(floatKey(-2.0), true));
}
