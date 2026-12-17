//! Which rows are read: by filters, and by ranges of rows. Every row that matches a filter comes
//! back, rows stay in the order of the file or of the ranges, and row groups and pages that are
//! not needed are not read.
//!
//! `tools/fixtures.py` has the recipe of each value of `pruning.parquet`, three row groups of 1,000
//! rows. The number of rows that come back shows which pages were read, since a page is read whole.
//! In the file for the ranges, what a row holds follows from its number, so a batch is checked
//! without another read. Pages that a read has no need of are overwritten, so that it would fail.

const std = @import("std");
const zparq = @import("zparq");
const cells = @import("cells.zig");
const support = @import("support.zig");

const Cell = cells.Cell;
const RecordBatchReader = zparq.RecordBatchReader;
const RowRange = zparq.RowRange;
const gpa = std.testing.allocator;
const predicate = zparq.predicate;

const fixture_rows = 3000;

fn keyOf(id: i64) ?i32 {
    if ((id >= 1000 and id < 1100) or @mod(id, 9) == 0) return null;
    return @intCast(@mod(@divTrunc(id, 100), 40));
}

const id_field = 0;
const key_field = 1;
const name_field = 2;
const tags_field = 3;

const Tags = struct { len: usize, first: i32 };

fn tagsOf(id: i64) ?Tags {
    if (@mod(id, 13) == 0) return null;
    if (@mod(id, 4) != 0) return .{ .len = 1, .first = @intCast(@mod(id, 3)) };
    return .{ .len = 2, .first = @intCast(id) };
}

fn expectTags(ids: []align(1) const i64, column: zparq.ColumnView) !void {
    try std.testing.expectEqual(ids.len, column.len);
    var lists = try column.batch.listView(gpa);
    defer lists.deinit(gpa);
    const elements = try column.batch.values(i32);
    for (ids, 0..) |id, row| {
        const expected = tagsOf(id);
        try std.testing.expectEqual(expected == null, lists.isNull(row));
        const tags = expected orelse continue;
        const slots = lists.slots(row);
        try std.testing.expectEqual(tags.len, slots.end - slots.start);
        try std.testing.expectEqual(tags.first, elements[slots.start]);
    }
}

fn readIds(allocator: std.mem.Allocator, reader: *const zparq.Reader, filter: []const predicate.Term) ![]i64 {
    var stream: RecordBatchReader = try .init(allocator, reader, .{ .fields = &.{id_field}, .filter = filter, .max_rows = 500 });
    defer stream.deinit();
    var ids: std.ArrayList(i64) = .empty;
    errdefer ids.deinit(allocator);
    while (try stream.next()) |batch| {
        for (try batch.columns[0].values(i64)) |id| try ids.append(allocator, id);
    }
    return ids.toOwnedSlice(allocator);
}

fn expectReturnedCovers(returned: []const i64, wanted: []const i64) !void {
    if (returned.len > 1) for (returned[1..], returned[0 .. returned.len - 1]) |next, previous| {
        try std.testing.expect(next > previous);
    };
    var at: usize = 0;
    for (wanted) |id| {
        while (at < returned.len and returned[at] < id) at += 1;
        try std.testing.expect(at < returned.len and returned[at] == id);
    }
}

fn Rows(comptime field: usize, comptime lo: i64, comptime hi: i64) type {
    return struct {
        fn match(id: i64) bool {
            const value = if (field == id_field) id else keyOf(id) orelse return false;
            return value >= lo and value <= hi;
        }
    };
}

fn idsWhere(match: *const fn (i64) bool) ![]i64 {
    var list: std.ArrayList(i64) = .empty;
    errdefer list.deinit(gpa);
    for (0..fixture_rows) |id| if (match(@intCast(id))) try list.append(gpa, @intCast(id));
    return list.toOwnedSlice(gpa);
}

inline fn isIn(lo: i64, hi: i64) predicate.Op {
    return .{ .between = .{ .lo = .{ .signed = lo }, .hi = .{ .signed = hi } } };
}

test "[failure] - [record batch]: the coverage check refuses a dropped, reordered, or repeated id" {
    try std.testing.expectError(error.TestUnexpectedResult, expectReturnedCovers(&.{ 1, 3 }, &.{ 1, 2, 3 }));
    try std.testing.expectError(error.TestUnexpectedResult, expectReturnedCovers(&.{ 1, 3, 2 }, &.{ 1, 2, 3 }));
    try std.testing.expectError(error.TestUnexpectedResult, expectReturnedCovers(&.{ 1, 2, 2, 3 }, &.{ 1, 2, 3 }));
    try expectReturnedCovers(&.{ 1, 2, 3 }, &.{ 1, 3 });
}

test "[integration] - [record batch]: a filter returns every match and reads whole pages that may hold one" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const Case = struct { what: []const u8, filter: []const predicate.Term, match: *const fn (i64) bool, returned: ?usize };
    for ([_]Case{
        .{ .what = "a range of the sorted ids", .filter = &.{.{ .field = id_field, .op = isIn(250, 349) }}, .match = Rows(id_field, 250, 349).match, .returned = 512 },
        .{ .what = "ids of the last row group alone", .filter = &.{.{ .field = id_field, .op = isIn(2500, 2600) }}, .match = Rows(id_field, 2500, 2600).match, .returned = 512 },
        .{ .what = "an id that no row group has", .filter = &.{.{ .field = id_field, .op = .{ .eq = .{ .signed = 5000 } } }}, .match = Rows(id_field, 5000, 5000).match, .returned = 0 },
        .{ .what = "a key that no row group has", .filter = &.{.{ .field = key_field, .op = .{ .eq = .{ .signed = 99 } } }}, .match = Rows(key_field, 99, 99).match, .returned = 0 },
        .{ .what = "a key of the first row group, on every page of it", .filter = &.{.{ .field = key_field, .op = .{ .eq = .{ .signed = 5 } } }}, .match = Rows(key_field, 5, 5).match, .returned = 1000 },
        .{ .what = "the least keys, on some pages of the first row group", .filter = &.{.{ .field = key_field, .op = .{ .le = .{ .signed = 2 } } }}, .match = Rows(key_field, 0, 2).match, .returned = 576 },
        .{ .what = "keys above the largest", .filter = &.{.{ .field = key_field, .op = .{ .gt = .{ .signed = 37 } } }}, .match = Rows(key_field, 38, 1 << 31).match, .returned = 0 },
        .{ .what = "two terms that no page meets together", .filter = &.{ .{ .field = id_field, .op = .{ .ge = .{ .signed = 1500 } } }, .{ .field = key_field, .op = isIn(3, 7) } }, .match = struct {
            fn match(id: i64) bool {
                return id >= 1500 and Rows(key_field, 3, 7).match(id);
            }
        }.match, .returned = 0 },
        .{ .what = "nulls, among them a page of nothing else", .filter = &.{.{ .field = key_field, .op = .is_null }}, .match = struct {
            fn match(id: i64) bool {
                return keyOf(id) == null;
            }
        }.match, .returned = null },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.what});
        const returned = try readIds(gpa, &reader, case.filter);
        defer gpa.free(returned);
        const wanted = try idsWhere(case.match);
        defer gpa.free(wanted);
        try expectReturnedCovers(returned, wanted);
        if (case.returned) |count| try std.testing.expectEqual(count, returned.len);
    }
}

test "[integration] - [record batch]: flat and nested columns stay aligned with the filtered rows" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = key_field, .op = .{ .eq = .{ .signed = 12 } } }};
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{ id_field, name_field, tags_field }, .filter = &filter, .max_rows = 300 });
    defer stream.deinit();
    var returned: std.ArrayList(i64) = .empty;
    defer returned.deinit(gpa);
    while (try stream.next()) |batch| {
        const ids = try batch.columns[0].values(i64);
        try std.testing.expectEqual(batch.rows, ids.len);
        try std.testing.expectEqual(batch.rows, batch.columns[1].len);
        for (ids, 0..) |id, row| {
            try std.testing.expectEqual(id, try std.fmt.parseInt(i64, batch.columns[1].byteArray(row)[1..], 10));
            try returned.append(gpa, id);
        }
        try expectTags(ids, batch.columns[2]);
    }
    const wanted = try idsWhere(Rows(key_field, 12, 12).match);
    defer gpa.free(wanted);
    try expectReturnedCovers(returned.items, wanted);
}

test "[integration] - [record batch]: a column the filter does not select is still pruned" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = id_field, .op = isIn(250, 349) }};
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{name_field}, .filter = &filter, .max_rows = 500 });
    defer stream.deinit();
    var ids: std.ArrayList(i64) = .empty;
    defer ids.deinit(gpa);
    while (try stream.next()) |batch| for (0..batch.rows) |row| {
        try ids.append(gpa, try std.fmt.parseInt(i64, batch.columns[0].byteArray(row)[1..], 10));
    };
    const wanted = try idsWhere(Rows(id_field, 250, 349).match);
    defer gpa.free(wanted);
    try expectReturnedCovers(ids.items, wanted);
    try std.testing.expectEqual(@as(usize, 512), ids.items.len);
}

const negative_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0000));

const float_order_values = [_]f64{
    -std.math.inf(f64), -0.0,              std.math.nan(f64), 1.0,
    std.math.nan(f64),  negative_nan,      std.math.nan(f64), std.math.nan(f64),
    0.0,                std.math.inf(f64), std.math.nan(f64), 2.0,
};

test "[integration] - [record batch]: IEEE total order bounds skip NaN-only spans and out-of-range pages" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: support.Table = try .of(arena.allocator(), .{ .id = &[_]i64{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 }, .d = &float_order_values });
    const bytes = try table.file(.{ .max_page_rows = 2 }, 4);
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    const field = reader.fieldIndex("d").?;
    const above = [_]predicate.Term{.{ .field = field, .op = .{ .gt = .{ .float = 2.0 } } }};
    const above_ids = try readIds(gpa, &reader, &above);
    defer gpa.free(above_ids);
    try std.testing.expectEqualSlices(i64, &.{ 8, 9 }, above_ids);
    const equal = [_]predicate.Term{.{ .field = field, .op = .{ .eq = .{ .float = 0.0 } } }};
    const equal_ids = try readIds(gpa, &reader, &equal);
    defer gpa.free(equal_ids);
    try std.testing.expectEqualSlices(i64, &.{ 0, 1, 8, 9 }, equal_ids);
    const below = [_]predicate.Term{.{ .field = field, .op = .{ .lt = .{ .float = 0.0 } } }};
    const below_ids = try readIds(gpa, &reader, &below);
    defer gpa.free(below_ids);
    try std.testing.expectEqualSlices(i64, &.{ 0, 1 }, below_ids);
}

test "[integration] - [record batch]: a TYPE_ORDER float file written by PyArrow keeps every match" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.float_order, .{});
    defer reader.deinit();
    const field = reader.fieldIndex("d").?;
    const cases = [_]struct { op: predicate.Op, wanted: []const i64 }{
        .{ .op = .{ .gt = .{ .float = 2.0 } }, .wanted = &.{9} },
        .{ .op = .{ .eq = .{ .float = 0.0 } }, .wanted = &.{ 1, 8 } },
        .{ .op = .{ .lt = .{ .float = 0.0 } }, .wanted = &.{0} },
        .{ .op = .{ .between = .{ .lo = .{ .float = -1.0 }, .hi = .{ .float = 1.0 } } }, .wanted = &.{ 1, 3, 8 } },
    };
    for (cases) |case| {
        const filter = [_]predicate.Term{.{ .field = field, .op = case.op }};
        const returned = try readIds(gpa, &reader, &filter);
        defer gpa.free(returned);
        try expectReturnedCovers(returned, case.wanted);
    }
}

test "[integration] - [record batch]: a file without statistics keeps every row" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.plain_crc, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .eq = .{ .signed = 2 } } }};
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{0}, .filter = &filter });
    defer stream.deinit();
    var total: usize = 0;
    while (try stream.next()) |batch| total += batch.rows;
    try std.testing.expectEqual(@as(usize, 3), total);
}

test "[failure] - [record batch]: rejects filters the leaf type or the schema cannot evaluate" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    const b = 0;
    const int32 = 1;
    const float64 = 4;
    const boolean_eq = [_]predicate.Term{.{ .field = b, .op = .{ .eq = .{ .signed = 1 } } }};
    try std.testing.expectError(error.UnsupportedPredicate, RecordBatchReader.init(gpa, &reader, .{ .filter = &boolean_eq }));
    const kind = [_]predicate.Term{.{ .field = int32, .op = .{ .eq = .{ .unsigned = 1 << 31 } } }};
    try std.testing.expectError(error.InvalidPredicate, RecordBatchReader.init(gpa, &reader, .{ .filter = &kind }));
    const nan = [_]predicate.Term{.{ .field = float64, .op = .{ .lt = .{ .float = std.math.nan(f64) } } }};
    try std.testing.expectError(error.UnsupportedPredicate, RecordBatchReader.init(gpa, &reader, .{ .filter = &nan }));
    const missing = [_]predicate.Term{.{ .field = 99, .op = .is_null }};
    try std.testing.expectError(error.ColumnOutOfRange, RecordBatchReader.init(gpa, &reader, .{ .filter = &missing }));
    const without_a_literal = [_]predicate.Term{.{ .field = b, .op = .is_not_null }};
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .filter = &without_a_literal });
    stream.deinit();
}

test "[failure] - [record batch]: a repeated field cannot be filtered" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const tags = [_]predicate.Term{.{ .field = tags_field, .op = .is_null }};
    try std.testing.expectError(error.UnsupportedPredicate, RecordBatchReader.init(gpa, &reader, .{ .filter = &tags }));
}

fn readZigzag(bytes: []const u8, at: *usize) !i64 {
    var value: u64 = 0;
    var shift: u6 = 0;
    while (true) {
        const byte = bytes[at.*];
        at.* += 1;
        value |= @as(u64, byte & 0x7f) << shift;
        if (byte & 0x80 == 0) break;
        shift += 7;
    }
    const half: i64 = @intCast(value >> 1);
    return if (value & 1 == 0) half else -half - 1;
}

fn locationsOf(reader: *const zparq.Reader, buffer: *std.ArrayList(u8), column: usize) ![]zparq.metadata.PageLocation {
    const chunk = reader.metadata.row_groups[0].columns[column];
    const bytes = try reader.indexBytes(buffer, chunk.offset_index.?);
    return zparq.metadata.parseOffsetIndex(gpa, bytes);
}

test "[failure] - [record batch]: a filtered range refuses a nested page that begins inside a record" {
    const file = try gpa.dupe(u8, support.fixtures.pruning);
    defer gpa.free(file);
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(gpa);

    var original = try zparq.openBuffer(gpa, file, .{});
    const tags = try locationsOf(&original, &buffer, tags_field);
    defer gpa.free(tags);
    const ids = try locationsOf(&original, &buffer, id_field);
    defer gpa.free(ids);
    const rows_in_group: i64 = original.metadata.row_groups[0].num_rows;
    original.deinit();
    var ids_that_start_inside: ?struct { page: usize, start: i64 } = null;
    search: for (1..tags.len) |k| {
        const end = if (k + 1 < tags.len) tags[k + 1].first_row else rows_in_group;
        for (ids) |id_page| if (id_page.first_row > tags[k].first_row and id_page.first_row < end) {
            ids_that_start_inside = .{ .page = k, .start = id_page.first_row };
            break :search;
        };
    }
    const found = ids_that_start_inside orelse return error.TestUnexpectedResult;

    const location = tags[found.page];
    const page_start: usize = @intCast(location.offset);
    const page = file[page_start..][0..@intCast(location.compressed_size)];
    var at: usize = 0;
    var type_and_sizes: [3]i64 = undefined;
    for (&type_and_sizes) |*number| {
        at += 1;
        number.* = try readZigzag(page, &at);
    }
    const payload_len: usize = @intCast(type_and_sizes[2]);
    const length_of_the_levels = 4;
    var levels = page.len - payload_len + length_of_the_levels;
    var header: u64 = 0;
    var shift: u6 = 0;
    while (true) : (shift += 7) {
        const byte = page[levels];
        levels += 1;
        header |= @as(u64, byte & 0x7f) << shift;
        if (byte & 0x80 == 0) break;
    }
    const is_repeated_run = header & 1 == 0;
    if (is_repeated_run) page[levels] = 1 else page[levels] |= 1;

    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = id_field, .op = .{ .ge = .{ .signed = found.start } } }};
    const result = blk: {
        var stream = RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ id_field, tags_field }, .filter = &filter }) catch |err| break :blk err;
        defer stream.deinit();
        while (stream.next() catch |err| break :blk err) |_| {}
        break :blk error.TestUnexpectedResult;
    };
    try std.testing.expectEqual(error.CorruptPage, result);
}

fn zigzagBytes(value: i64, out: *[10]u8) []const u8 {
    var rest: u64 = @as(u64, @intCast(value)) << 1;
    var len: usize = 0;
    while (true) : (len += 1) {
        const byte: u8 = @intCast(rest & 0x7f);
        rest >>= 7;
        if (rest == 0) {
            out[len] = byte;
            return out[0 .. len + 1];
        }
        out[len] = byte | 0x80;
    }
}

test "[failure] - [record batch]: a filtered range refuses an OffsetIndex page outside its chunk" {
    const file = try gpa.dupe(u8, support.fixtures.pruning);
    defer gpa.free(file);
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(gpa);

    var original = try zparq.openBuffer(gpa, file, .{});
    const declared = (try original.chunkSpan(0, 0)).declared;
    const index_span = original.metadata.row_groups[0].columns[0].offset_index.?;
    const ids = try locationsOf(&original, &buffer, id_field);
    defer gpa.free(ids);
    const next = try locationsOf(&original, &buffer, key_field);
    defer gpa.free(next);
    original.deinit();
    const index_at: usize = @intCast(index_span.offset);
    const index_bytes = file[index_at..][0..@intCast(index_span.length)];

    var old_buf: [10]u8 = undefined;
    var new_buf: [10]u8 = undefined;
    const old_bytes = zigzagBytes(ids[1].offset, &old_buf);
    var replacement: ?i64 = null;
    for (next) |location| {
        if (location.offset < declared) continue;
        if (zigzagBytes(location.offset, &new_buf).len == old_bytes.len) {
            replacement = location.offset;
            break;
        }
    }
    const value = replacement orelse return error.TestUnexpectedResult;
    const new_bytes = zigzagBytes(value, &new_buf);
    const at = std.mem.indexOf(u8, index_bytes, old_bytes) orelse return error.TestUnexpectedResult;
    @memcpy(index_bytes[at..][0..new_bytes.len], new_bytes);

    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = id_field, .op = .{ .ge = .{ .signed = ids[1].first_row + 1 } } }};
    try std.testing.expectError(error.InvalidMetadata, RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .filter = &filter, .max_rows = 500 }));
}

test "[failure] - [record batch]: a filtered range refuses a repeated page whose index row is wrong" {
    const file = try gpa.dupe(u8, support.fixtures.pruning);
    defer gpa.free(file);
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(gpa);

    var original = try zparq.openBuffer(gpa, file, .{});
    const index_span = original.metadata.row_groups[0].columns[tags_field].offset_index.?;
    const tags = try locationsOf(&original, &buffer, tags_field);
    defer gpa.free(tags);
    original.deinit();
    const location = tags[1];
    const index_at: usize = @intCast(index_span.offset);
    const index_bytes = file[index_at..][0..@intCast(index_span.length)];

    var offset_buf: [10]u8 = undefined;
    var size_buf: [10]u8 = undefined;
    var old_buf: [10]u8 = undefined;
    var new_buf: [10]u8 = undefined;
    const offset_bytes = zigzagBytes(location.offset, &offset_buf);
    const size_bytes = zigzagBytes(location.compressed_size, &size_buf);
    const old_bytes = zigzagBytes(location.first_row, &old_buf);
    const i32_field = "\x15";
    const i64_field = "\x16";
    const end = "\x00";
    const pattern = try std.mem.concat(gpa, u8, &.{ i64_field, offset_bytes, i32_field, size_bytes, i64_field, old_bytes, end });
    defer gpa.free(pattern);
    const at = std.mem.indexOf(u8, index_bytes, pattern) orelse return error.TestUnexpectedResult;
    const row_at = at + pattern.len - 1 - old_bytes.len;
    const new_bytes = zigzagBytes(location.first_row - 1, &new_buf);
    if (new_bytes.len != old_bytes.len) return error.TestUnexpectedResult;
    @memcpy(index_bytes[row_at..][0..new_bytes.len], new_bytes);

    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .ge = .{ .signed = location.first_row } } }};
    const result = blk: {
        var stream = RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ id_field, tags_field }, .filter = &filter, .max_rows = 500 }) catch |err| break :blk err;
        defer stream.deinit();
        while (stream.next() catch |err| break :blk err) |_| {}
        break :blk error.TestUnexpectedResult;
    };
    try std.testing.expectEqual(error.CorruptPage, result);
}

test "[failure] - [record batch]: a filter refuses an index larger than its byte limit" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{ .max_index_bytes = 1 });
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .ge = .{ .signed = 1500 } } }};
    try std.testing.expectError(error.IndexTooLarge, RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .filter = &filter, .max_rows = 500 }));
}

test "[failure] - [record batch]: le and gt terms refuse NaN and literals of the wrong kind" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    const nan = std.math.nan(f64);
    for ([_]struct { []const u8, predicate.Op, anyerror }{
        .{ "f64", .{ .le = .{ .float = nan } }, error.UnsupportedPredicate },
        .{ "f32", .{ .gt = .{ .float = nan } }, error.UnsupportedPredicate },
        .{ "i32", .{ .gt = .{ .unsigned = 1 << 31 } }, error.InvalidPredicate },
        .{ "i64", .{ .le = .{ .float = 1.0 } }, error.InvalidPredicate },
    }) |case| {
        const field, const op, const expected = case;
        const filter = [_]predicate.Term{.{ .field = reader.fieldIndex(field).?, .op = op }};
        try std.testing.expectError(expected, RecordBatchReader.init(gpa, &reader, .{ .filter = &filter }));
    }
}

test "[integration] - [record batch]: a literal of the other sign prunes by the bounds" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.logical_types, .{});
    defer reader.deinit();
    const above_u32 = [_]predicate.Term{.{ .field = reader.fieldIndex("u32").?, .op = .{ .gt = .{ .signed = std.math.maxInt(u32) } } }};
    var unsigned_stream = try RecordBatchReader.init(gpa, &reader, .{ .filter = &above_u32 });
    defer unsigned_stream.deinit();
    try std.testing.expect((try unsigned_stream.next()) == null);
    const above_i16 = [_]predicate.Term{.{ .field = reader.fieldIndex("i16").?, .op = .{ .gt = .{ .unsigned = std.math.maxInt(i16) } } }};
    var signed_stream = try RecordBatchReader.init(gpa, &reader, .{ .filter = &above_i16 });
    defer signed_stream.deinit();
    try std.testing.expect((try signed_stream.next()) == null);
}

test "[integration] - [record batch]: a leaf without an OffsetIndex drops the rows before a filtered range" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    for (reader.metadata.row_groups) |*group| group.columns[id_field].offset_index = null;
    const filter = [_]predicate.Term{.{ .field = key_field, .op = .{ .eq = .{ .signed = 28 } } }};
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .fields = &.{ id_field, tags_field }, .filter = &filter, .max_rows = 300 });
    defer stream.deinit();
    var returned: std.ArrayList(i64) = .empty;
    defer returned.deinit(gpa);
    while (try stream.next()) |batch| {
        const ids = try batch.columns[0].values(i64);
        for (ids) |id| try returned.append(gpa, id);
        try expectTags(ids, batch.columns[1]);
    }
    const wanted = try idsWhere(Rows(key_field, 28, 28).match);
    defer gpa.free(wanted);
    try expectReturnedCovers(returned.items, wanted);
    try std.testing.expectEqual(@as(usize, 424), returned.items.len);
}

const case_rows = 64;

fn codeOf(id: usize) ?[7]u8 {
    if (id % 9 == 4) return null;
    return @splat(@intCast('A' + id % 5));
}

fn priceOf(id: usize) ?i32 {
    if (id % 6 == 5) return null;
    return @as(i32, @intCast(37 * id)) - 900;
}

fn numberOf(cell: Cell) ?i32 {
    return if (cell.isNull()) null else @intCast(cell.integer().?);
}

fn readCaseRows(reader: *const zparq.Reader, filter: []const predicate.Term) ![]i64 {
    var stream: RecordBatchReader = try .init(gpa, reader, .{ .filter = filter, .max_rows = 7 });
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    var ids: std.ArrayList(i64) = .empty;
    errdefer ids.deinit(gpa);
    while (try stream.nextArray()) |batch| {
        var array = batch;
        defer array.release.?(&array);
        for (0..@intCast(array.length)) |row| {
            const record: Cell = .of(&schema, &array, row);
            const id: usize = @intCast(record.child(0).integer().?);
            const code = record.child(1);
            const price = record.child(2);
            try ids.append(gpa, @intCast(id));
            try std.testing.expectEqual(codeOf(id) == null, code.isNull());
            if (codeOf(id)) |bytes| try std.testing.expectEqualStrings(&bytes, code.fixed());
            try std.testing.expectEqual(priceOf(id), numberOf(price));
        }
    }
    return ids.toOwnedSlice(gpa);
}

fn expectCodes(reader: *zparq.Reader) !void {
    var codes = try reader.readColumn(gpa, 0, 1, .{});
    defer codes.deinit(gpa);
    try std.testing.expectEqual(@as(usize, case_rows), codes.rowCount());
    for (0..case_rows) |id| {
        const code = codeOf(id);
        try std.testing.expectEqual(code == null, codes.isNull(id));
        if (code) |bytes| try std.testing.expectEqualSlices(u8, &bytes, codes.byteArray(id));
    }
}

test "[integration] - [record batch]: a filtered read of a dictionary chunk seeks past its dictionary from a buffer and a file" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "case.parquet", .data = support.fixtures.case_dictionary });
    const file = try tmp.dir.openFile(std.testing.io, "case.parquet", .{});
    defer file.close(std.testing.io);
    var buffered = try zparq.openBuffer(gpa, support.fixtures.case_dictionary, .{});
    defer buffered.deinit();
    var positioned = try zparq.openFile(gpa, std.testing.io, file, .{});
    defer positioned.deinit();
    for ([_]*zparq.Reader{ &buffered, &positioned }) |reader| {
        try expectCodes(reader);
        const all = try readCaseRows(reader, &.{});
        defer gpa.free(all);
        try std.testing.expectEqual(@as(usize, case_rows), all.len);
        const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = 40 }, .hi = .{ .signed = 50 } } } }};
        const kept = try readCaseRows(reader, &filter);
        defer gpa.free(kept);
        var wanted: [11]i64 = undefined;
        for (&wanted, 40..) |*id, value| id.* = @intCast(value);
        try expectReturnedCovers(kept, &wanted);
        try std.testing.expect(kept.len < case_rows and kept[0] > 0);
    }
}

// --- Ranges of rows ---

const group_rows = 300;
const groups = 2;

const range_schema = [_]zparq.metadata.SchemaNode{
    .{ .name = "schema", .num_children = 4 },
    .{ .name = "id", .repetition = .required, .physical_type = .int64 },
    .{ .name = "name", .repetition = .optional, .physical_type = .byte_array, .logical_type = .string },
    .{ .name = "list", .repetition = .optional, .num_children = 1, .logical_type = .list },
    .{ .name = "list", .repetition = .repeated, .num_children = 1 },
    .{ .name = "element", .repetition = .optional, .physical_type = .int32 },
    .{ .name = "point", .repetition = .optional, .num_children = 1 },
    .{ .name = "x", .repetition = .optional, .physical_type = .double },
};

const range_leaves = [_]zparq.ColumnChunk{
    .{ .physical_type = .int64 },
    .{ .physical_type = .byte_array, .max_definition_level = 1 },
    .{ .physical_type = .int32, .max_definition_level = 3, .max_repetition_level = 1, .element_definition_level = 2 },
    .{ .physical_type = .double, .max_definition_level = 2 },
};

fn nameOf(row: usize) ?[]const u8 {
    return if (row % 7 == 3) null else ([_][]const u8{ "a", "", "ccc", "é", "zinc" })[row % 5];
}

fn lengthOf(row: usize) ?usize {
    return if (row % 11 == 5) null else row * 7 % 6;
}

fn elementOf(row: usize, k: usize) ?i32 {
    return if ((row + k) % 9 == 4) null else @intCast(row * 10 + k);
}

fn xOf(row: usize) ?f64 {
    return if (row % 13 == 2 or row % 13 == 4) null else @as(f64, @floatFromInt(row)) / 4;
}

fn append(batch: *zparq.ColumnChunk, definition: u16, repetition: u16, value: ?[]const u8) !void {
    if (batch.max_definition_level > 0) try batch.def_levels.append(gpa, definition);
    if (batch.max_repetition_level > 0) try batch.rep_levels.append(gpa, repetition);
    const present = definition == batch.max_definition_level;
    batch.len += 1;
    batch.null_entries += @intFromBool(!present);
    batch.row_count += @intFromBool(repetition == 0);
    const bytes = value orelse return;
    if (batch.max_definition_level > 0) {
        if (batch.value_count % 8 == 0) try batch.validity_bits.append(gpa, 0);
        if (present) batch.validity_bits.items[batch.value_count / 8] |= @as(u8, 1) << @intCast(batch.value_count % 8);
        batch.null_slots += @intFromBool(!present);
    }
    if (batch.physical_type == .byte_array) {
        if (batch.value_count == 0) try batch.offsets.append(gpa, 0);
        if (present) try batch.bytes.appendSlice(gpa, bytes);
        try batch.offsets.append(gpa, @intCast(batch.bytes.items.len));
    } else try batch.value_bytes.appendSlice(gpa, bytes);
    batch.value_count += 1;
}

fn writeFile(options: zparq.writer.WriterOptions) ![]u8 {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &range_schema, options);
    defer writer.deinit();
    for (0..groups) |group| {
        try writer.beginRowGroup(group_rows);
        for (range_leaves, 0..) |leaf, column| {
            var batch = leaf;
            defer batch.deinit(gpa);
            for (group * group_rows..(group + 1) * group_rows) |row| switch (column) {
                0 => try append(&batch, 0, 0, std.mem.asBytes(&@as(i64, @intCast(row)))),
                1 => try append(&batch, @intFromBool(nameOf(row) != null), 0, nameOf(row) orelse ""),
                2 => {
                    const length = lengthOf(row) orelse 0;
                    if (length == 0) try append(&batch, @intFromBool(lengthOf(row) != null), 0, null);
                    for (0..length) |k| {
                        const element = elementOf(row, k);
                        try append(&batch, if (element == null) 2 else 3, @intFromBool(k > 0), std.mem.asBytes(&@as(i32, element orelse 0)));
                    }
                },
                else => try append(&batch, if (row % 13 == 2) 0 else if (xOf(row) == null) 1 else 2, 0, std.mem.asBytes(&@as(f64, xOf(row) orelse 0))),
            };
            try writer.appendLeaf(&batch);
            try writer.endColumn();
        }
    }
    try writer.finish();
    return output.toOwnedSlice();
}

fn expectRows(batch: *const zparq.RecordBatch, first: usize) !void {
    var rows: [groups * group_rows]usize = undefined;
    for (rows[0..batch.rows], first..) |*row, number| row.* = number;
    try expectListed(batch, rows[0..batch.rows]);
}

fn expectListed(batch: *const zparq.RecordBatch, numbers: []const usize) !void {
    try std.testing.expectEqual(numbers.len, batch.rows);
    const ids = try batch.columns[0].values(i64);
    const xs = try batch.columns[3].values(f64);
    var lists = try batch.columns[2].batch.listView(gpa);
    defer lists.deinit(gpa);
    const elements = try batch.columns[2].batch.values(i32);
    try std.testing.expectEqual(batch.rows, lists.len());
    for (numbers, 0..) |row, i| {
        try std.testing.expectEqual(@as(i64, @intCast(row)), ids[i]);
        try std.testing.expectEqual(nameOf(row) == null, batch.columns[1].isNull(i));
        if (nameOf(row)) |name| try std.testing.expectEqualStrings(name, batch.columns[1].byteArray(i));
        try std.testing.expectEqual(xOf(row) == null, batch.columns[3].isNull(i));
        if (xOf(row)) |x| try std.testing.expectEqual(x, xs[i]);
        try std.testing.expectEqual(lengthOf(row) == null, lists.isNull(i));
        const slots = lists.slots(i);
        try std.testing.expectEqual(lengthOf(row) orelse 0, slots.end - slots.start);
        for (slots.start..slots.end, 0..) |slot, k| {
            try std.testing.expectEqual(elementOf(row, k) == null, batch.columns[2].batch.isNull(slot));
            if (elementOf(row, k)) |element| try std.testing.expectEqual(element, elements[slot]);
        }
    }
}

fn expectArray(stream: *RecordBatchReader, array: *const zparq.arrow.Array, numbers: []const usize) !void {
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    try std.testing.expectEqual(numbers.len, @as(usize, @intCast(array.length)));
    try std.testing.expect(cells.countsNulls(&schema, array));
    for (numbers, 0..) |row, i| {
        const record: Cell = .of(&schema, array, i);
        try std.testing.expectEqual(@as(i128, @intCast(row)), record.child(0).integer().?);
        const name = record.child(1);
        try std.testing.expectEqual(nameOf(row) == null, name.isNull());
        if (nameOf(row)) |text| try std.testing.expectEqualStrings(text, name.bytes());
        const list = record.child(2);
        const start, const end = list.range();
        try std.testing.expectEqual(lengthOf(row) == null, list.isNull());
        try std.testing.expectEqual(lengthOf(row) orelse 0, end - start);
        for (start..end, 0..) |j, k| {
            const element = list.element(j);
            try std.testing.expectEqual(elementOf(row, k), numberOf(element));
        }
        const point = record.child(3);
        try std.testing.expectEqual(xOf(row), if (point.isNull() or point.child(0).isNull()) null else point.child(0).float());
    }
}

fn expectRange(stream: *const RecordBatchReader, first: usize, rows: usize) !void {
    const start = first % group_rows;
    try std.testing.expectEqual(RowRange{ .group = first / group_rows, .start = start, .end = start + rows }, stream.batchRange());
}

const layouts = [_]zparq.writer.WriterOptions{
    .{ .max_page_rows = 20, .compression = .uncompressed },
    .{ .max_page_rows = 64, .page_version = .v2, .compression = .zstd, .dictionary = .all },
    .{ .max_page_rows = 1000, .dictionary = .all, .compression = .snappy },
    .{ .max_page_rows = 33, .compression = .uncompressed, .dictionary = .all, .max_dictionary_page_bytes = 200, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_byte_array, .float = .byte_stream_split } },
    .{ .max_page_rows = 20, .page_index = false },
};

test "[property] - [row ranges]: any ranges in any order give their rows, from one stream" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for (layouts, 0..) |options, layout| {
        const bytes = try writeFile(options);
        defer gpa.free(bytes);
        var reader = try zparq.openBuffer(gpa, bytes, .{});
        defer reader.deinit();
        for ([_]bool{ false, true }) |gather| {
            const max_rows = random.intRangeAtMost(usize, 1, 90);
            const limited = random.uintLessThan(u8, 4) == 0;
            var stream: RecordBatchReader = try .init(gpa, &reader, .{
                .rows = &.{},
                .gather = gather,
                .max_rows = max_rows,
                .max_output_bytes = if (limited) 700 else 1 << 20,
                .dictionary_fields = if ((layout % 2 == 0) == gather) &.{1} else &.{},
            });
            defer stream.deinit();
            try std.testing.expectEqual(null, try stream.next());
            var last: RowRange = .{ .group = 0, .start = 0, .end = 0 };
            for (0..12) |_| {
                var buffer: [9]RowRange = undefined;
                const ranges = buffer[0..random.intRangeAtMost(usize, 1, buffer.len)];
                for (ranges) |*range| {
                    const start = random.uintAtMost(u64, group_rows);
                    range.* = .{ .group = random.uintLessThan(usize, groups), .start = start, .end = start + random.uintAtMost(u64, @min(group_rows - start, 40)) };
                    if (random.uintLessThan(u8, 4) != 0) {
                        range.* = .{ .group = last.group, .start = @min(group_rows, last.end + random.uintAtMost(u64, 30)), .end = 0 };
                        range.end = @min(group_rows, range.start + random.uintAtMost(u64, 12));
                    }
                    last = range.*;
                }
                try stream.selectRows(ranges);
                try expectSelected(&stream, ranges, gather, if (limited) null else max_rows, random);
            }
        }
    }
}

fn expectSelected(stream: *RecordBatchReader, ranges: []const RowRange, gather: bool, max_rows: ?usize, random: std.Random) !void {
    var numbers: std.ArrayList(usize) = .empty;
    defer numbers.deinit(gpa);
    const arrays = random.boolean();
    const leaves_early = random.uintLessThan(u8, 5) == 0;
    var next: usize = 0;
    while (next < ranges.len) {
        numbers.clearRetainingCapacity();
        while (next < ranges.len) : (next += 1) {
            const range = ranges[next];
            const base = range.group * group_rows;
            const last = numbers.getLastOrNull();
            if (last != null and range.group != last.? / group_rows) break;
            if (range.start == range.end) continue;
            if (last != null and (!gather or base + range.start <= last.?)) break;
            for (range.start..range.end) |row| try numbers.append(gpa, base + @as(usize, @intCast(row)));
        }
        var done: usize = 0;
        while (done < numbers.items.len) {
            const left = numbers.items[done..];
            const rows = if (arrays) blk: {
                var array = (try stream.nextArray()).?;
                defer array.release.?(&array);
                const rows: usize = @intCast(array.length);
                try std.testing.expect(rows > 0 and rows <= left.len);
                try expectArray(stream, &array, left[0..rows]);
                break :blk rows;
            } else blk: {
                const batch = (try stream.next()).?;
                try std.testing.expect(batch.rows > 0 and batch.rows <= left.len);
                try expectListed(batch, left[0..batch.rows]);
                break :blk batch.rows;
            };
            if (max_rows) |limit| try std.testing.expectEqual(@min(limit, left.len), rows);
            const start = left[0] % group_rows;
            try std.testing.expectEqual(RowRange{ .group = left[0] / group_rows, .start = start, .end = left[rows - 1] % group_rows + 1 }, stream.batchRange());
            done += rows;
            if (leaves_early) return;
        }
    }
    try std.testing.expectEqual(null, try stream.next());
}

test "[integration] - [row ranges]: a filter narrows the ranges, and rewind starts them again" {
    const bytes = try writeFile(.{ .max_page_rows = 10 });
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    const filter = [_]zparq.predicate.Term{.{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = 95 }, .hi = .{ .signed = 104 } } } }};
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .filter = &filter, .rows = &.{ .{ .group = 0, .start = 0, .end = 97 }, .{ .group = 0, .start = 102, .end = 300 }, .{ .group = 1, .start = 0, .end = 300 } } });
    defer stream.deinit();
    for (0..2) |_| {
        const first = (try stream.next()).?;
        try std.testing.expectEqual(@as(usize, 7), first.rows);
        try expectRows(first, 90);
        try expectRange(&stream, 90, 7);
        const second = (try stream.next()).?;
        try std.testing.expectEqual(@as(usize, 8), second.rows);
        try expectRows(second, 102);
        try expectRange(&stream, 102, 8);
        try std.testing.expectEqual(null, try stream.next());
        stream.rewind();
    }
    for ([_]bool{ false, true }) |gather| {
        var touching: RecordBatchReader = try .init(gpa, &reader, .{ .filter = &filter, .gather = gather, .rows = &.{ .{ .group = 0, .start = 92, .end = 95 }, .{ .group = 0, .start = 95, .end = 99 } } });
        defer touching.deinit();
        try expectRows((try touching.next()).?, 92);
        try expectRange(&touching, 92, if (gather) 7 else 3);
        if (!gather) try expectRows((try touching.next()).?, 95);
        try std.testing.expectEqual(null, try touching.next());
    }
}

test "[failure] - [row ranges]: a range outside its row group is refused and changes nothing" {
    const bytes = try writeFile(.{});
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    const good = [_]RowRange{.{ .group = 1, .start = 5, .end = 9 }};
    const Case = struct { range: RowRange, err: anyerror };
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .rows = &good });
    defer stream.deinit();
    for ([_]Case{
        .{ .range = .{ .group = groups, .start = 0, .end = 1 }, .err = error.RowGroupOutOfRange },
        .{ .range = .{ .group = 0, .start = 0, .end = group_rows + 1 }, .err = error.RowOutOfRange },
        .{ .range = .{ .group = 0, .start = 9, .end = 8 }, .err = error.RowOutOfRange },
    }) |case| {
        try std.testing.expectError(case.err, stream.selectRows(&.{ good[0], case.range }));
        try std.testing.expectError(case.err, RecordBatchReader.init(gpa, &reader, .{ .rows = &.{case.range} }));
    }
    try std.testing.expectError(error.InvalidOptions, RecordBatchReader.init(gpa, &reader, .{ .rows = &good, .row_groups = &.{0} }));
    const batch = (try stream.next()).?;
    try std.testing.expectEqual(@as(usize, 4), batch.rows);
    try expectRows(batch, group_rows + 5);
}

fn destroyPages(reader: *zparq.Reader, bytes: []u8, from: i64, to: i64, dictionaries: bool) !void {
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(gpa);
    for (reader.metadata.row_groups[0].columns) |chunk| {
        const pages = try zparq.metadata.parseOffsetIndex(gpa, try reader.indexBytes(&buffer, chunk.offset_index.?));
        defer gpa.free(pages);
        for (pages) |page| if (page.first_row >= from and page.first_row < to) {
            @memset(bytes[@intCast(page.offset)..][0..@intCast(page.compressed_size)], 0xff);
        };
        if (dictionaries) if (chunk.dictionary_page_offset) |start| {
            @memset(bytes[@intCast(start)..@intCast(pages[0].offset)], 0xff);
        };
    }
}

test "[unit] - [row ranges]: rows further on in a page are read without reading the page again" {
    const bytes = try writeFile(.{ .max_page_rows = 50, .dictionary = .all, .compression = .zstd });
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .rows = &.{.{ .group = 0, .start = 2, .end = 4 }} });
    defer stream.deinit();
    try expectRows((try stream.next()).?, 2);
    try destroyPages(&reader, bytes, 0, 1, true);
    for ([_][2]u64{ .{ 4, 5 }, .{ 6, 9 }, .{ 9, 9 }, .{ 9, 12 } }) |rows| {
        try stream.selectRows(&.{.{ .group = 0, .start = rows[0], .end = rows[1] }});
        if (rows[0] < rows[1]) try expectRows((try stream.next()).?, @intCast(rows[0]));
        try std.testing.expectEqual(null, try stream.next());
    }
    try stream.selectRows(&.{.{ .group = 0, .start = 120, .end = 130 }});
    try expectRows((try stream.next()).?, 120);
    try stream.selectRows(&.{.{ .group = 0, .start = 0, .end = 3 }});
    try std.testing.expect(std.meta.isError(stream.next()));
    try stream.selectRows(&.{.{ .group = 1, .start = 7, .end = 8 }});
    try expectRows((try stream.next()).?, group_rows + 7);
}

test "[unit] - [row ranges]: gathered rows share a batch, and pages without them are not read" {
    const bytes = try writeFile(.{ .max_page_rows = 50, .dictionary = .all, .compression = .zstd });
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    try destroyPages(&reader, bytes, 50, 200, false);
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .gather = true, .rows = &.{ .{ .group = 0, .start = 3, .end = 6 }, .{ .group = 0, .start = 20, .end = 21 }, .{ .group = 0, .start = 260, .end = 262 }, .{ .group = 1, .start = 9, .end = 10 } } });
    defer stream.deinit();
    try expectListed((try stream.next()).?, &.{ 3, 4, 5, 20, 260, 261 });
    try std.testing.expectEqual(RowRange{ .group = 0, .start = 3, .end = 262 }, stream.batchRange());
    try expectListed((try stream.next()).?, &.{group_rows + 9});
    try std.testing.expectEqual(null, try stream.next());
    try stream.selectRows(&.{.{ .group = 0, .start = 60, .end = 61 }});
    try std.testing.expect(std.meta.isError(stream.next()));
}

fn rangesOnce(allocator: std.mem.Allocator, bytes: []const u8) !void {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var stream: RecordBatchReader = try .init(allocator, &reader, .{ .rows = &.{.{ .group = 0, .start = 100, .end = 110 }} });
    defer stream.deinit();
    while (try stream.next()) |_| {}
    try stream.selectRows(&.{ .{ .group = 0, .start = 112, .end = 120 }, .{ .group = 1, .start = 3, .end = 40 }, .{ .group = 0, .start = 0, .end = 5 } });
    while (try stream.nextArray()) |next| {
        var array = next;
        array.release.?(&array);
    }
}

test "[failure] - [row ranges]: an allocation failure at any point leaks nothing" {
    const bytes = try writeFile(.{ .max_page_rows = 40, .dictionary = .all });
    defer gpa.free(bytes);
    try std.testing.checkAllAllocationFailures(gpa, rangesOnce, .{bytes});
}

test "[integration] - [record batch]: a filter reads the pages of a column inside a struct" {
    const bytes = try writeFile(.{ .max_page_rows = 10 });
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    const x = reader.findColumn("point.x").?;
    const filter = [_]zparq.predicate.Term{.{ .column = x, .op = .{ .between = .{ .lo = .{ .float = 100 }, .hi = .{ .float = 101 } } } }};
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .filter = &filter });
    defer stream.deinit();
    const batch = (try stream.next()).?;
    try std.testing.expectEqual(@as(usize, 10), batch.rows);
    try expectRows(batch, 400);
    try std.testing.expectEqual(null, try stream.next());
}

test "[failure] - [record batch]: a term names one column, and none inside a list" {
    const bytes = try writeFile(.{});
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    const Case = struct { term: zparq.predicate.Term, err: anyerror };
    for ([_]Case{
        .{ .term = .{ .op = .is_null }, .err = error.InvalidPredicate },
        .{ .term = .{ .field = 0, .column = 0, .op = .is_null }, .err = error.InvalidPredicate },
        .{ .term = .{ .column = 4, .op = .is_null }, .err = error.ColumnOutOfRange },
        .{ .term = .{ .column = reader.findColumn("list.list.element").?, .op = .is_null }, .err = error.UnsupportedPredicate },
        .{ .term = .{ .field = 3, .op = .is_null }, .err = error.UnsupportedPredicate },
    }) |case| try std.testing.expectError(case.err, RecordBatchReader.init(gpa, &reader, .{ .filter = &.{case.term} }));
}

test "[integration] - [reader]: a file inside another file reads as it does alone" {
    const bytes = try writeFile(.{ .max_page_rows = 30, .dictionary = .all, .compression = .snappy });
    defer gpa.free(bytes);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const before = "before";
    {
        const outer = try tmp.dir.createFile(io, "outer", .{});
        defer outer.close(io);
        try outer.writePositionalAll(io, before, 0);
        try outer.writePositionalAll(io, bytes, before.len);
        try outer.writePositionalAll(io, "after", before.len + bytes.len);
    }
    const outer = try tmp.dir.openFile(io, "outer", .{});
    defer outer.close(io);
    var reader = try zparq.openFileRegion(gpa, io, outer, before.len, bytes.len, .{});
    defer reader.deinit();
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .max_rows = 70 });
    defer stream.deinit();
    var row: usize = 0;
    while (try stream.next()) |batch| : (row += batch.rows) try expectRows(batch, row);
    try std.testing.expectEqual(@as(usize, groups * group_rows), row);
    try stream.selectRows(&.{.{ .group = 1, .start = 250, .end = 260 }});
    try expectRows((try stream.next()).?, group_rows + 250);
    var column = try reader.readColumn(gpa, 1, 0, .{});
    defer column.deinit(gpa);
    try std.testing.expectEqual(@as(i64, group_rows), (try column.values(i64))[0]);

    try std.testing.expectError(error.InvalidMagic, zparq.openFileRegion(gpa, io, outer, before.len, bytes.len - 1, .{}));
    try std.testing.expectError(error.Truncated, zparq.openFileRegion(gpa, io, outer, before.len, bytes.len + 100, .{}));
    try std.testing.expectError(error.Truncated, zparq.openFileRegion(gpa, io, outer, std.math.maxInt(u64), bytes.len, .{}));
    try std.testing.expectError(error.Truncated, zparq.openFileRegion(gpa, io, outer, before.len, 3, .{}));
}

test "[unit] - [record batch reader]: an array takes a list's elements from its window, and the levels stay" {
    const bytes = try writeFile(.{ .max_page_rows = 50 });
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    var numbers: [groups * group_rows]usize = undefined;
    for (&numbers, 0..) |*number, row| number.* = row;
    for ([_]usize{ 1, 37, numbers.len }) |max_rows| {
        var stream: RecordBatchReader = try .init(gpa, &reader, .{ .max_rows = max_rows });
        defer stream.deinit();
        var row: usize = 0;
        while (try stream.nextArray()) |next| {
            var array = next;
            defer array.release.?(&array);
            const count: usize = @intCast(array.length);
            try expectArray(&stream, &array, numbers[row..][0..count]);
            const list = array.children.?[2];
            const ends: [*]const i32 = @ptrCast(@alignCast(list.buffers.?[1].?));
            const elements = list.children.?[0].length;
            try std.testing.expectEqual(0, ends[0]);
            try std.testing.expectEqual(elements, ends[count]);
            try std.testing.expect(stream.leaves[2].pages.batch.def_levels.capacity >= elements);
            row += count;
        }
        try std.testing.expectEqual(numbers.len, row);
    }
}
