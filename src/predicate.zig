//! Predicates over columns with one value per row, and the rules that decide whether a
//! row group or a page can hold a row that matches them.
//!
//! A predicate is a conjunction of terms. A term compares one column with one
//! or two literal values, or tests nullness. The rules only ever rule rows
//! out: a row group or page is skipped when its statistics or page index show
//! that no row in it can match. Missing, malformed, or unordered statistics
//! never skip anything, and a row is never tested here, so the stream returns
//! a superset of the matching rows.
//!
//! Literals are physical values. An integer literal is compared exactly with
//! the column's integers, and a byte literal in unsigned byte order. Decimals
//! stored as bytes are not ordered that way, so they are not supported. A float
//! literal keeps the rows of a FLOAT column that match it in DOUBLE, and those
//! that match it once it is rounded to FLOAT: query engines do one or the other.
//!
//! Bounds are used as bounds. A truncated bound is inexact but still a bound:
//! the writer keeps a prefix of the minimum and increments the last byte of a
//! truncated maximum. NaN rows never match a non-NaN literal, and a NaN bound
//! never prunes by itself. Under IEEE 754 total order, a NaN minimum and maximum
//! mean every non-null value is NaN, so the span can be skipped.

const std = @import("std");

const metadata = @import("metadata.zig");

/// A literal of a term.
pub const Literal = union(enum) {
    signed: i64,
    unsigned: u64,
    float: f64,
    bytes: []const u8,
};

/// Inclusive bounds of a `between` term.
pub const Range = struct { lo: Literal, hi: Literal };

pub const Op = union(enum) {
    eq: Literal,
    lt: Literal,
    le: Literal,
    gt: Literal,
    ge: Literal,
    between: Range,
    is_null,
    is_not_null,
};

/// One condition on one column, named by `field` or by `column`: one of the two is set.
pub const Term = struct {
    /// A flat top-level field, by its index among the root's children (`Reader.fieldIndex`).
    field: ?usize = null,
    /// A leaf column, by its index in the file (`Reader.findColumn`), which may be inside
    /// structs. A column inside a list has no value of its own for a row, so it is refused.
    column: ?usize = null,
    op: Op,
};

pub const Error = error{ InvalidPredicate, UnsupportedPredicate };

/// The facts about a leaf that decide how its literals compare.
pub const Column = struct {
    physical: metadata.PhysicalType,
    /// Integer annotated as unsigned.
    unsigned: bool = false,
    /// A DECIMAL annotation. Decimals stored as bytes are not ordered as bytes.
    decimal: bool = false,
};

/// The column facts of a flat leaf and its schema node.
pub fn columnOf(column: metadata.Column, node: metadata.SchemaNode) Column {
    return .{ .physical = column.physical_type, .unsigned = isUnsigned(node), .decimal = isDecimal(node) };
}

fn isUnsigned(node: metadata.SchemaNode) bool {
    if (node.logical_type) |logical| return switch (logical) {
        .integer => |integer| !integer.signed,
        else => false,
    };
    const converted = node.converted_type orelse return false;
    return switch (converted) {
        .uint_8, .uint_16, .uint_32, .uint_64 => true,
        else => false,
    };
}

fn isDecimal(node: metadata.SchemaNode) bool {
    if (node.logical_type) |logical| return logical == .decimal;
    return node.converted_type == .decimal;
}

/// Checks that `term` can be evaluated on `column`: the literal kinds match,
/// the leaf type is ordered, and no comparison uses NaN.
pub fn check(term: Term, column: Column) Error!void {
    switch (term.op) {
        .is_null, .is_not_null => {},
        .eq => |value| try checkValue(column, value),
        .lt => |value| try checkValue(column, value),
        .le => |value| try checkValue(column, value),
        .gt => |value| try checkValue(column, value),
        .ge => |value| try checkValue(column, value),
        .between => |range| {
            try checkValue(column, range.lo);
            try checkValue(column, range.hi);
        },
    }
}

/// The largest value of an integer leaf of `physical` width and the given sign.
fn integerMax(physical: metadata.PhysicalType, unsigned: bool) i128 {
    return switch (physical) {
        .int32 => if (unsigned) std.math.maxInt(u32) else std.math.maxInt(i32),
        .int64 => if (unsigned) std.math.maxInt(u64) else std.math.maxInt(i64),
        else => unreachable,
    };
}

/// The value of an integer literal of either sign.
fn integerLiteral(value: Literal) ?i128 {
    return switch (value) {
        .signed => |s| s,
        .unsigned => |u| u,
        else => null,
    };
}

fn checkValue(column: Column, value: Literal) Error!void {
    switch (column.physical) {
        // A literal of the other sign must be within the leaf's range, so a
        // negative literal never matches an unsigned leaf.
        .int32, .int64 => switch (value) {
            .signed => |s| if (column.unsigned and (s < 0 or s > integerMax(column.physical, true))) return error.InvalidPredicate,
            .unsigned => |u| if (!column.unsigned and u > integerMax(column.physical, false)) return error.InvalidPredicate,
            else => return error.InvalidPredicate,
        },
        .float, .double => switch (value) {
            .float => |literal| if (std.math.isNan(literal)) return error.UnsupportedPredicate,
            else => return error.InvalidPredicate,
        },
        .byte_array => {
            if (column.decimal) return error.UnsupportedPredicate;
            if (value != .bytes) return error.InvalidPredicate;
        },
        else => return error.UnsupportedPredicate,
    }
}

/// What the column order of a leaf says about its min and max.
pub const Order = enum {
    /// The order is unknown, absent, or not one of the orders below: bounds are never used.
    unordered,
    /// TYPE_ORDER: the leaf's type defines the order of its bounds.
    type_defined,
    /// IEEE_754_TOTAL_ORDER on a FLOAT or DOUBLE leaf.
    ieee_754_total,
};

/// What one row group or page knows about a column: its row count, its null
/// count when known, and its bounds when known.
pub const Bounds = struct {
    rows: u64,
    nulls: ?u64 = null,
    min: ?[]const u8 = null,
    max: ?[]const u8 = null,
    order: Order = .type_defined,
};

/// Compares a stored bound with a literal. Null when the bound cannot be
/// compared: a wrong length or a NaN.
fn compareBound(column: Column, bytes: []const u8, value: Literal) ?std.math.Order {
    switch (column.physical) {
        .int32 => {
            if (bytes.len != 4) return null;
            const raw = std.mem.readInt(u32, bytes[0..4], .little);
            const stored: i128 = if (column.unsigned) raw else @as(i32, @bitCast(raw));
            return std.math.order(stored, integerLiteral(value) orelse return null);
        },
        .int64 => {
            if (bytes.len != 8) return null;
            const raw = std.mem.readInt(u64, bytes[0..8], .little);
            const stored: i128 = if (column.unsigned) raw else @as(i64, @bitCast(raw));
            return std.math.order(stored, integerLiteral(value) orelse return null);
        },
        .float => {
            if (bytes.len != 4) return null;
            const stored: f32 = @bitCast(std.mem.readInt(u32, bytes[0..4], .little));
            if (std.math.isNan(stored)) return null;
            const literal = switch (value) {
                .float => |f| f,
                else => return null,
            };
            return std.math.order(@as(f64, stored), literal);
        },
        .double => {
            if (bytes.len != 8) return null;
            const stored: f64 = @bitCast(std.mem.readInt(u64, bytes[0..8], .little));
            if (std.math.isNan(stored)) return null;
            const literal = switch (value) {
                .float => |f| f,
                else => return null,
            };
            return std.math.order(stored, literal);
        },
        .byte_array => {
            const literal = switch (value) {
                .bytes => |b| b,
                else => return null,
            };
            return std.mem.order(u8, bytes, literal);
        },
        else => return null,
    }
}

/// Whether both bounds are NaN. Under IEEE 754 total order the bounds of a
/// column are NaN only when every non-null value is NaN.
fn allNaN(column: Column, min: ?[]const u8, max: ?[]const u8) bool {
    return isNanBound(column, min orelse return false) and isNanBound(column, max orelse return false);
}

fn isNanBound(column: Column, bytes: []const u8) bool {
    return switch (column.physical) {
        .float => bytes.len == 4 and std.math.isNan(@as(f32, @bitCast(std.mem.readInt(u32, bytes[0..4], .little)))),
        .double => bytes.len == 8 and std.math.isNan(@as(f64, @bitCast(std.mem.readInt(u64, bytes[0..8], .little)))),
        else => false,
    };
}

/// The literal rounded to the width of a FLOAT column. A comparison that allows equality
/// keeps every row with it that it keeps in DOUBLE. One that does not would lose the rows that
/// lie between the two, so it takes the literal as it is.
fn rounded(column: Column, value: Literal) Literal {
    return if (column.physical == .float and value == .float) .{ .float = @as(f32, @floatCast(value.float)) } else value;
}

// Each helper answers "may this bound allow the comparison"; an unknown bound allows it.

fn minAtMost(column: Column, min: ?[]const u8, value: Literal) bool {
    const bound = min orelse return true;
    const order = compareBound(column, bound, rounded(column, value)) orelse return true;
    return order != .gt;
}

fn minBelow(column: Column, min: ?[]const u8, value: Literal) bool {
    const bound = min orelse return true;
    const order = compareBound(column, bound, value) orelse return true;
    return order == .lt;
}

fn maxAtLeast(column: Column, max: ?[]const u8, value: Literal) bool {
    const bound = max orelse return true;
    const order = compareBound(column, bound, rounded(column, value)) orelse return true;
    return order != .lt;
}

fn maxAbove(column: Column, max: ?[]const u8, value: Literal) bool {
    const bound = max orelse return true;
    const order = compareBound(column, bound, value) orelse return true;
    return order == .gt;
}

/// Whether a row group or page with `bounds` may hold a row that matches `op`.
pub fn mayMatch(op: Op, column: Column, bounds: Bounds) bool {
    switch (op) {
        .is_null => return if (bounds.nulls) |nulls| nulls > 0 else true,
        .is_not_null => return if (bounds.nulls) |nulls| nulls < bounds.rows else true,
        else => {},
    }
    // A comparison never matches a null, so an all-null span has no match.
    if (bounds.nulls) |nulls| if (nulls >= bounds.rows) return false;
    if (bounds.order == .unordered) return true;
    // A NaN matches no comparison with a non-NaN literal, so a span whose
    // non-null values are all NaN has no match.
    if (bounds.order == .ieee_754_total and allNaN(column, bounds.min, bounds.max)) return false;
    return switch (op) {
        .eq => |value| minAtMost(column, bounds.min, value) and maxAtLeast(column, bounds.max, value),
        .lt => |value| minBelow(column, bounds.min, value),
        .le => |value| minAtMost(column, bounds.min, value),
        .gt => |value| maxAbove(column, bounds.max, value),
        .ge => |value| maxAtLeast(column, bounds.max, value),
        .between => |range| minAtMost(column, bounds.min, range.hi) and maxAtLeast(column, bounds.max, range.lo),
        .is_null, .is_not_null => unreachable,
    };
}

/// A half-open span of rows in a row group.
pub const Interval = struct {
    start: u64,
    end: u64,
};

/// Appends `start..end` to `list`, merging it into the last span when they touch.
pub fn appendInterval(allocator: std.mem.Allocator, list: *std.ArrayList(Interval), start: u64, end: u64) std.mem.Allocator.Error!void {
    if (start >= end) return;
    if (list.items.len > 0 and list.items[list.items.len - 1].end == start) {
        list.items[list.items.len - 1].end = end;
        return;
    }
    try list.append(allocator, .{ .start = start, .end = end });
}

/// The row spans of a row group's pages that may match `op`, from the
/// ColumnIndex and the OffsetIndex of the same chunk. The two must describe
/// the same pages. `rows` is the row group's row count.
pub fn pageRanges(
    allocator: std.mem.Allocator,
    op: Op,
    column: Column,
    rows: u64,
    locations: []const metadata.PageLocation,
    index: metadata.ColumnIndex,
    order: Order,
) (std.mem.Allocator.Error || error{InvalidMetadata})![]Interval {
    var list: std.ArrayList(Interval) = .empty;
    errdefer list.deinit(allocator);
    for (locations, 0..) |location, page| {
        const start: u64 = @intCast(location.first_row);
        const end: u64 = if (page + 1 < locations.len) @intCast(locations[page + 1].first_row) else rows;
        if (end < start or end > rows) return error.InvalidMetadata;
        const page_rows = end - start;
        const all_null = index.null_pages[page];
        const nulls: ?u64 = if (all_null) page_rows else if (index.null_counts) |counts| countOf(counts[page], page_rows) else null;
        const bounds: Bounds = .{
            .rows = page_rows,
            .nulls = nulls,
            .min = if (all_null) null else index.min_values[page],
            .max = if (all_null) null else index.max_values[page],
            .order = order,
        };
        if (mayMatch(op, column, bounds)) try appendInterval(allocator, &list, start, end);
    }
    return list.toOwnedSlice(allocator);
}

/// A null count as a row count, or null when it is negative or above `rows`.
pub fn countOf(count: i64, rows: u64) ?u64 {
    if (count < 0) return null;
    const value: u64 = @intCast(count);
    return if (value > rows) null else value;
}

/// The spans that lie in both `a` and `b`. Both lists are sorted and disjoint.
pub fn intersect(allocator: std.mem.Allocator, a: []const Interval, b: []const Interval) std.mem.Allocator.Error![]Interval {
    var list: std.ArrayList(Interval) = .empty;
    errdefer list.deinit(allocator);
    var i: usize = 0;
    var j: usize = 0;
    while (i < a.len and j < b.len) {
        const start = @max(a[i].start, b[j].start);
        const end = @min(a[i].end, b[j].end);
        if (start < end) try list.append(allocator, .{ .start = start, .end = end });
        if (a[i].end < b[j].end) i += 1 else j += 1;
    }
    return list.toOwnedSlice(allocator);
}

test "[unit] - [predicate]: checks literal kinds against the leaf type" {
    const int32: Column = .{ .physical = .int32 };
    const int64: Column = .{ .physical = .int64 };
    const uint32: Column = .{ .physical = .int32, .unsigned = true };
    try check(.{ .field = 0, .op = .{ .eq = .{ .signed = 1 } } }, int64);
    try check(.{ .field = 0, .op = .{ .ge = .{ .unsigned = 1 } } }, uint32);
    // A literal of the other sign is accepted within the leaf's range.
    try check(.{ .field = 0, .op = .{ .eq = .{ .unsigned = 1 } } }, int64);
    try check(.{ .field = 0, .op = .{ .eq = .{ .signed = std.math.maxInt(u32) } } }, uint32);
    try check(.{ .field = 0, .op = .{ .eq = .{ .unsigned = std.math.maxInt(i32) } } }, int32);
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .unsigned = 1 << 63 } } }, int64));
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .unsigned = 1 << 31 } } }, int32));
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .signed = -1 } } }, uint32));
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .signed = 1 << 32 } } }, uint32));
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .bytes = "a" } } }, int64));
    try std.testing.expectError(error.UnsupportedPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .float = std.math.nan(f64) } } }, .{ .physical = .double }));
    try std.testing.expectError(error.UnsupportedPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .signed = 1 } } }, .{ .physical = .boolean }));
    try std.testing.expectError(error.UnsupportedPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .bytes = "a" } } }, .{ .physical = .byte_array, .decimal = true }));
    try check(.{ .field = 0, .op = .is_null }, .{ .physical = .int96 });
}

test "[unit] - [predicate]: integer bounds keep every row that may match" {
    const column: Column = .{ .physical = .int64 };
    var min: [8]u8 = undefined;
    var max: [8]u8 = undefined;
    std.mem.writeInt(i64, &min, 10, .little);
    std.mem.writeInt(i64, &max, 20, .little);
    const bounds: Bounds = .{ .rows = 5, .nulls = 0, .min = &min, .max = &max };
    try std.testing.expect(mayMatch(.{ .eq = .{ .signed = 15 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .eq = .{ .signed = 9 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .lt = .{ .signed = 10 } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .le = .{ .signed = 10 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .signed = 20 } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .ge = .{ .signed = 20 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .between = .{ .lo = .{ .signed = 21 }, .hi = .{ .signed = 30 } } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .between = .{ .lo = .{ .signed = 0 }, .hi = .{ .signed = 9 } } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .between = .{ .lo = .{ .signed = 20 }, .hi = .{ .signed = 25 } } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .unsigned = 20 } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .ge = .{ .unsigned = 20 } }, column, bounds));
}

test "[unit] - [predicate]: unsigned bounds compare as unsigned" {
    const column: Column = .{ .physical = .int32, .unsigned = true };
    var min: [4]u8 = undefined;
    var max: [4]u8 = undefined;
    std.mem.writeInt(u32, &min, 1, .little);
    std.mem.writeInt(u32, &max, 0xFFFF_FFF0, .little);
    const bounds: Bounds = .{ .rows = 2, .nulls = 0, .min = &min, .max = &max };
    try std.testing.expect(mayMatch(.{ .ge = .{ .unsigned = 0x8000_0000 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .unsigned = 0xFFFF_FFF0 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .signed = 0xFFFF_FFF0 } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .eq = .{ .signed = 1 } }, column, bounds));
}

test "[unit] - [predicate]: NaN and malformed bounds never prune" {
    const column: Column = .{ .physical = .double };
    var nan_bytes: [8]u8 = undefined;
    var one: [8]u8 = undefined;
    std.mem.writeInt(u64, &nan_bytes, @bitCast(std.math.nan(f64)), .little);
    std.mem.writeInt(u64, &one, @bitCast(@as(f64, 1.0)), .little);
    // A NaN minimum disables the minimum side: `< 0` keeps the span, and the
    // maximum (1.0) still prunes `> 100`.
    const nan_min: Bounds = .{ .rows = 4, .nulls = 0, .min = &nan_bytes, .max = &one };
    try std.testing.expect(mayMatch(.{ .lt = .{ .float = 0.0 } }, column, nan_min));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .float = 100.0 } }, column, nan_min));
    const short: Bounds = .{ .rows = 4, .nulls = 0, .min = "abc", .max = "abc" };
    try std.testing.expect(mayMatch(.{ .eq = .{ .float = 5.0 } }, column, short));
}

test "[unit] - [predicate]: a FLOAT row stays when either width of the literal matches it" {
    const column: Column = .{ .physical = .float };
    // The FLOAT nearest 0.1 lies above it, and the one nearest 0.3 above it too; the one nearest
    // 0.7 lies below it.
    for ([_]f64{ 0.1, 0.3, 0.7, 0.5 }) |literal| {
        const value: f32 = @floatCast(literal);
        var stored: [4]u8 = undefined;
        std.mem.writeInt(u32, &stored, @bitCast(value), .little);
        const bounds: Bounds = .{ .rows = 1, .nulls = 0, .min = &stored, .max = &stored };
        const wide: f64 = value;
        try std.testing.expect(mayMatch(.{ .eq = .{ .float = literal } }, column, bounds));
        try std.testing.expect(mayMatch(.{ .le = .{ .float = literal } }, column, bounds));
        try std.testing.expect(mayMatch(.{ .ge = .{ .float = literal } }, column, bounds));
        try std.testing.expect(mayMatch(.{ .between = .{ .lo = .{ .float = literal }, .hi = .{ .float = literal } } }, column, bounds));
        try std.testing.expectEqual(wide < literal, mayMatch(.{ .lt = .{ .float = literal } }, column, bounds));
        try std.testing.expectEqual(wide > literal, mayMatch(.{ .gt = .{ .float = literal } }, column, bounds));
        try std.testing.expect(!mayMatch(.{ .eq = .{ .float = literal + 0.1 } }, column, bounds));
    }
}

test "[unit] - [predicate]: byte bounds compare in unsigned byte order" {
    const column: Column = .{ .physical = .byte_array };
    const bounds: Bounds = .{ .rows = 3, .nulls = 0, .min = "Al", .max = "Ke" };
    try std.testing.expect(mayMatch(.{ .eq = .{ .bytes = "Bob" } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .eq = .{ .bytes = "Zed" } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .lt = .{ .bytes = "Al" } }, column, bounds));
    // Bytes above 0x7f sort above ASCII, as they do in the unsigned order.
    try std.testing.expect(!mayMatch(.{ .ge = .{ .bytes = "\xff" } }, column, bounds));
}

test "[unit] - [predicate]: null counts decide the null tests and empty spans" {
    const column: Column = .{ .physical = .int32 };
    const none: Bounds = .{ .rows = 4, .nulls = 0 };
    try std.testing.expect(!mayMatch(.is_null, column, none));
    try std.testing.expect(mayMatch(.is_not_null, column, none));
    const all: Bounds = .{ .rows = 4, .nulls = 4 };
    try std.testing.expect(!mayMatch(.is_not_null, column, all));
    try std.testing.expect(!mayMatch(.{ .eq = .{ .signed = 1 } }, column, all));
    const unknown: Bounds = .{ .rows = 4 };
    try std.testing.expect(mayMatch(.is_null, column, unknown));
    try std.testing.expect(mayMatch(.{ .eq = .{ .signed = 1 } }, column, unknown));
    const unordered: Bounds = .{ .rows = 4, .nulls = 0, .min = "\x09\x00\x00\x00", .max = "\x09\x00\x00\x00", .order = .unordered };
    try std.testing.expect(mayMatch(.{ .eq = .{ .signed = 1 } }, column, unordered));
}

test "[unit] - [predicate]: page ranges merge adjacent matching pages" {
    const allocator = std.testing.allocator;
    const locations = [_]metadata.PageLocation{
        .{ .offset = 4, .compressed_size = 10, .first_row = 0 },
        .{ .offset = 20, .compressed_size = 10, .first_row = 10 },
        .{ .offset = 40, .compressed_size = 10, .first_row = 20 },
        .{ .offset = 60, .compressed_size = 10, .first_row = 30 },
    };
    // Page k holds values 10k..10k+9, except page 2, which is all null.
    var page_min: [4][8]u8 = undefined;
    var page_max: [4][8]u8 = undefined;
    for (0..4) |page| {
        std.mem.writeInt(i64, &page_min[page], @intCast(page * 10), .little);
        std.mem.writeInt(i64, &page_max[page], @intCast(page * 10 + 9), .little);
    }
    const index: metadata.ColumnIndex = .{
        .null_pages = &.{ false, false, true, false },
        .min_values = &.{ page_min[0][0..], page_min[1][0..], "", page_min[3][0..] },
        .max_values = &.{ page_max[0][0..], page_max[1][0..], "", page_max[3][0..] },
    };
    const ranges = try pageRanges(allocator, .{ .ge = .{ .signed = 5 } }, .{ .physical = .int64 }, 40, &locations, index, .type_defined);
    defer allocator.free(ranges);
    try std.testing.expectEqualSlices(Interval, &.{ .{ .start = 0, .end = 20 }, .{ .start = 30, .end = 40 } }, ranges);
    const not_null = try pageRanges(allocator, .is_not_null, .{ .physical = .int64 }, 40, &locations, index, .type_defined);
    defer allocator.free(not_null);
    try std.testing.expectEqualSlices(Interval, &.{ .{ .start = 0, .end = 20 }, .{ .start = 30, .end = 40 } }, not_null);
    const common = try intersect(allocator, ranges, &.{.{ .start = 5, .end = 35 }});
    defer allocator.free(common);
    try std.testing.expectEqualSlices(Interval, &.{ .{ .start = 5, .end = 20 }, .{ .start = 30, .end = 35 } }, common);
}

test "[unit] - [predicate]: under IEEE total order a span of NaN bounds matches no comparison" {
    const column: Column = .{ .physical = .double };
    var nan_bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &nan_bytes, @bitCast(std.math.nan(f64)), .little);
    const span: Bounds = .{ .rows = 4, .nulls = 0, .min = &nan_bytes, .max = &nan_bytes, .order = .ieee_754_total };
    try std.testing.expect(!mayMatch(.{ .eq = .{ .float = 0.0 } }, column, span));
    try std.testing.expect(!mayMatch(.{ .le = .{ .float = 1.0 } }, column, span));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .float = -1.0e300 } }, column, span));
    try std.testing.expect(!mayMatch(.{ .between = .{ .lo = .{ .float = -1.0 }, .hi = .{ .float = 1.0 } } }, column, span));
    // Nulls do not match a comparison either, and the null tests still see them.
    const with_nulls: Bounds = .{ .rows = 4, .nulls = 1, .min = &nan_bytes, .max = &nan_bytes, .order = .ieee_754_total };
    try std.testing.expect(!mayMatch(.{ .ge = .{ .float = 0.0 } }, column, with_nulls));
    try std.testing.expect(mayMatch(.is_null, column, with_nulls));
    try std.testing.expect(mayMatch(.is_not_null, column, with_nulls));
    // Under TYPE_ORDER a NaN bound says nothing, so the span may match.
    var type_defined = span;
    type_defined.order = .type_defined;
    try std.testing.expect(mayMatch(.{ .eq = .{ .float = 0.0 } }, column, type_defined));
}

test "[unit] - [predicate]: under IEEE total order a minimum of -0.0 and a maximum of +0.0 keep both zeros" {
    const column: Column = .{ .physical = .double };
    var min: [8]u8 = undefined;
    var max: [8]u8 = undefined;
    std.mem.writeInt(u64, &min, @bitCast(@as(f64, -0.0)), .little);
    std.mem.writeInt(u64, &max, @bitCast(@as(f64, 0.0)), .little);
    const zeros: Bounds = .{ .rows = 2, .nulls = 0, .min = &min, .max = &max, .order = .ieee_754_total };
    try std.testing.expect(mayMatch(.{ .eq = .{ .float = 0.0 } }, column, zeros));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .float = 0.0 } }, column, zeros));
    try std.testing.expect(!mayMatch(.{ .lt = .{ .float = 0.0 } }, column, zeros));
}
