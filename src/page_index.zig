//! The page index of a column chunk: its OffsetIndex, which locates each data
//! page, and its ColumnIndex, which gives each page's bounds.

const std = @import("std");

const thrift = @import("thrift.zig");

const Error = @import("metadata.zig").Error;

/// One data page of a column chunk, from its OffsetIndex.
pub const PageLocation = struct {
    /// Absolute file offset of the page header.
    offset: i64,
    compressed_size: i32,
    /// Index within the row group of the page's first row.
    first_row: i64,
};

/// The ColumnIndex of a chunk, with one entry per data page. The bounds
/// borrow from the index bytes.
pub const ColumnIndex = struct {
    null_pages: []const bool,
    min_values: []const []const u8,
    max_values: []const []const u8,
    null_counts: ?[]const i64 = null,
};

/// Parses an OffsetIndex. Pages must start at non-decreasing rows, the first at row 0.
pub fn parseOffsetIndex(allocator: std.mem.Allocator, bytes: []const u8) Error![]PageLocation {
    var r = thrift.Reader.init(bytes);
    var locations: ?[]PageLocation = null;
    errdefer if (locations) |items| allocator.free(items);
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .list) {
            if (locations != null) return error.InvalidThrift;
            const list = try r.readListBegin();
            if (list.elem != .@"struct") return error.InvalidThrift;
            const items = try allocator.alloc(PageLocation, list.len);
            locations = items;
            for (items) |*location| location.* = try parsePageLocation(&r);
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    const items = locations orelse return error.InvalidMetadata;
    var previous: i64 = 0;
    for (items, 0..) |location, i| {
        if (location.offset < 0 or location.compressed_size < 0) return error.InvalidMetadata;
        if (i == 0 and location.first_row != 0) return error.InvalidMetadata;
        if (location.first_row < previous) return error.InvalidMetadata;
        previous = location.first_row;
    }
    return items;
}

fn parsePageLocation(r: *thrift.Reader) Error!PageLocation {
    try r.enter();
    defer r.depth -= 1;
    var offset: ?i64 = null;
    var size: ?i32 = null;
    var first_row: ?i64 = null;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i64) {
            offset = try r.readI64();
        } else try r.skipField(field.type),
        2 => if (field.type == .i32) {
            size = try r.readI32();
        } else try r.skipField(field.type),
        3 => if (field.type == .i64) {
            first_row = try r.readI64();
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    return .{
        .offset = offset orelse return error.InvalidThrift,
        .compressed_size = size orelse return error.InvalidThrift,
        .first_row = first_row orelse return error.InvalidThrift,
    };
}

/// Parses a ColumnIndex. The three page lists must have one entry per page;
/// `null_counts` is optional and must match when present.
pub fn parseColumnIndex(allocator: std.mem.Allocator, bytes: []const u8) Error!ColumnIndex {
    var r = thrift.Reader.init(bytes);
    var index: ColumnIndex = .{ .null_pages = &.{}, .min_values = &.{}, .max_values = &.{} };
    var seen_nulls = false;
    var seen_min = false;
    var seen_max = false;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .list) {
            if (seen_nulls) return error.InvalidThrift;
            const list = try r.readListBegin();
            const flags = try allocator.alloc(bool, list.len);
            for (flags) |*flag| {
                if (list.elem != .bool_true and list.elem != .bool_false) return error.InvalidThrift;
                // A bool list element is 1 for true and 2 for false, but the
                // Go Thrift library writes 0 for false, so both mean false.
                flag.* = switch (try r.readByte()) {
                    1 => true,
                    0, 2 => false,
                    else => return error.InvalidThrift,
                };
            }
            index.null_pages = flags;
            seen_nulls = true;
        } else try r.skipField(field.type),
        2 => if (field.type == .list) {
            if (seen_min) return error.InvalidThrift;
            index.min_values = try parseBinaryList(allocator, &r);
            seen_min = true;
        } else try r.skipField(field.type),
        3 => if (field.type == .list) {
            if (seen_max) return error.InvalidThrift;
            index.max_values = try parseBinaryList(allocator, &r);
            seen_max = true;
        } else try r.skipField(field.type),
        5 => if (field.type == .list) {
            const list = try r.readListBegin();
            if (list.elem != .i64) return error.InvalidThrift;
            const counts = try allocator.alloc(i64, list.len);
            for (counts) |*count| count.* = try r.readI64();
            index.null_counts = counts;
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    if (!seen_nulls or !seen_min or !seen_max) return error.InvalidMetadata;
    const pages = index.null_pages.len;
    if (index.min_values.len != pages or index.max_values.len != pages) return error.InvalidMetadata;
    if (index.null_counts) |counts| if (counts.len != pages) return error.InvalidMetadata;
    return index;
}

fn parseBinaryList(allocator: std.mem.Allocator, r: *thrift.Reader) Error![]const []const u8 {
    const list = try r.readListBegin();
    if (list.elem != .binary) return error.InvalidThrift;
    const items = try allocator.alloc([]const u8, list.len);
    for (items) |*item| item.* = try r.readBinary();
    return items;
}

test "[edge] - [column index]: reads 0 and 2 as false in the null_pages list" {
    // Compact protocol, hand-built. Field 1 null_pages: list of 3 bools,
    // written 0 (as the Go Thrift library writes false), 1, and 2. Fields 2
    // and 3 min_values and max_values: lists of 3 binaries "a", "", "c" and
    // "b", "", "d". Then stop.
    const bytes = [_]u8{
        0x19, 0x31, 0x00, 0x01, 0x02,
        0x19, 0x38, 0x01, 'a',  0x00,
        0x01, 'c',  0x19, 0x38, 0x01,
        'b',  0x00, 0x01, 'd',  0x00,
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const index = try parseColumnIndex(arena.allocator(), &bytes);
    try std.testing.expectEqualSlices(bool, &.{ false, true, false }, index.null_pages);
    try std.testing.expectEqualStrings("c", index.min_values[2]);
    try std.testing.expectEqualStrings("d", index.max_values[2]);
}

test "[failure] - [column index]: rejects a null_pages flag that is not a bool" {
    const bytes = [_]u8{ 0x19, 0x11, 0x03, 0x19, 0x18, 0x00, 0x19, 0x18, 0x00, 0x00 };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidThrift, parseColumnIndex(arena.allocator(), &bytes));
}
