//! Filtered record batches: every matching row comes back, rows stay in the order of the file, and
//! row groups and pages that cannot match are not read.
//!
//! `tools/fixtures.py` has the recipe of each value of `pruning.parquet`, three row groups of 1,000
//! rows. The number of rows that come back shows which pages were read, since a page is read whole.
//! Other tests change an index or a page, which the read has to notice.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

const predicate = zparq.predicate;

const rows = 3000;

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
    var stream = try zparq.RecordBatchReader.init(allocator, reader, .{ .fields = &.{id_field}, .filter = filter, .max_rows = 500 });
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
    for (0..rows) |id| if (match(@intCast(id))) try list.append(gpa, @intCast(id));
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
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ id_field, name_field, tags_field }, .filter = &filter, .max_rows = 300 });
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
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{name_field}, .filter = &filter, .max_rows = 500 });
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

fn writeFloatOrder(allocator: std.mem.Allocator, output: *std.Io.Writer.Allocating) !void {
    var writer = try zparq.writer.Writer.init(allocator, &output.writer, &.{
        .{ .name = "id", .physical_type = .int64, .nullable = false },
        .{ .name = "d", .physical_type = .double, .nullable = false },
    }, .{ .max_page_rows = 2 });
    defer writer.deinit();
    for (0..3) |group| {
        var ids_values: [4]i64 = undefined;
        for (&ids_values, 0..) |*id, i| id.* = @intCast(group * 4 + i);
        var ids: zparq.ColumnChunk = .{ .physical_type = .int64, .len = 4, .value_count = 4, .row_count = 4 };
        defer ids.deinit(allocator);
        try ids.value_bytes.appendSlice(allocator, std.mem.sliceAsBytes(&ids_values));
        var doubles: zparq.ColumnChunk = .{ .physical_type = .double, .len = 4, .value_count = 4, .row_count = 4 };
        defer doubles.deinit(allocator);
        try doubles.value_bytes.appendSlice(allocator, std.mem.sliceAsBytes(float_order_values[group * 4 ..][0..4]));
        try writer.writeBatch(&.{ .{ .batch = &ids, .offset = 0, .len = 4 }, .{ .batch = &doubles, .offset = 0, .len = 4 } });
    }
    try writer.finish();
}

test "[integration] - [record batch]: IEEE total order bounds skip NaN-only spans and out-of-range pages" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try writeFloatOrder(gpa, &output);
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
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
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .filter = &filter });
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
    try std.testing.expectError(error.UnsupportedPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &boolean_eq }));
    const kind = [_]predicate.Term{.{ .field = int32, .op = .{ .eq = .{ .unsigned = 1 << 31 } } }};
    try std.testing.expectError(error.InvalidPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &kind }));
    const nan = [_]predicate.Term{.{ .field = float64, .op = .{ .lt = .{ .float = std.math.nan(f64) } } }};
    try std.testing.expectError(error.UnsupportedPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &nan }));
    const missing = [_]predicate.Term{.{ .field = 99, .op = .is_null }};
    try std.testing.expectError(error.ColumnOutOfRange, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &missing }));
    const without_a_literal = [_]predicate.Term{.{ .field = b, .op = .is_not_null }};
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &without_a_literal });
    stream.deinit();
}

test "[failure] - [record batch]: a repeated field cannot be filtered" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const tags = [_]predicate.Term{.{ .field = tags_field, .op = .is_null }};
    try std.testing.expectError(error.UnsupportedPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &tags }));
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
    const group_rows: i64 = original.metadata.row_groups[0].num_rows;
    original.deinit();
    var ids_that_start_inside: ?struct { page: usize, start: i64 } = null;
    search: for (1..tags.len) |k| {
        const end = if (k + 1 < tags.len) tags[k + 1].first_row else group_rows;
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
        var stream = zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ id_field, tags_field }, .filter = &filter }) catch |err| break :blk err;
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
    try std.testing.expectError(error.InvalidMetadata, zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .filter = &filter, .max_rows = 500 }));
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
        var stream = zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ id_field, tags_field }, .filter = &filter, .max_rows = 500 }) catch |err| break :blk err;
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
    try std.testing.expectError(error.IndexTooLarge, zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .filter = &filter, .max_rows = 500 }));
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
        try std.testing.expectError(expected, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &filter }));
    }
}

test "[integration] - [record batch]: a literal of the other sign prunes by the bounds" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.logical_types, .{});
    defer reader.deinit();
    const above_u32 = [_]predicate.Term{.{ .field = reader.fieldIndex("u32").?, .op = .{ .gt = .{ .signed = std.math.maxInt(u32) } } }};
    var unsigned_stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &above_u32 });
    defer unsigned_stream.deinit();
    try std.testing.expect((try unsigned_stream.next()) == null);
    const above_i16 = [_]predicate.Term{.{ .field = reader.fieldIndex("i16").?, .op = .{ .gt = .{ .unsigned = std.math.maxInt(i16) } } }};
    var signed_stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &above_i16 });
    defer signed_stream.deinit();
    try std.testing.expect((try signed_stream.next()) == null);
}

test "[integration] - [record batch]: a leaf without an OffsetIndex drops the rows before a filtered range" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    for (reader.metadata.row_groups) |*group| group.columns[id_field].offset_index = null;
    const filter = [_]predicate.Term{.{ .field = key_field, .op = .{ .eq = .{ .signed = 28 } } }};
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ id_field, tags_field }, .filter = &filter, .max_rows = 300 });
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

fn readCaseRows(reader: *const zparq.Reader, filter: []const predicate.Term) ![]i64 {
    var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .filter = filter, .max_rows = 7 });
    defer stream.deinit();
    var ids: std.ArrayList(i64) = .empty;
    errdefer ids.deinit(gpa);
    while (try stream.nextArray()) |batch| {
        var array = batch;
        defer array.release.?(&array);
        const children = array.children.?;
        const id_values: [*]const i32 = @ptrCast(@alignCast(children[0].buffers.?[1].?));
        const codes: [*]const u8 = @ptrCast(children[1].buffers.?[1].?);
        const prices: [*]const u8 = @ptrCast(children[2].buffers.?[1].?);
        for (0..@intCast(array.length)) |row| {
            const id: usize = @intCast(id_values[row]);
            try ids.append(gpa, @intCast(id));
            const code = codeOf(id);
            try std.testing.expectEqual(code != null, support.validAt(children[1], row));
            if (code) |bytes| try std.testing.expectEqualSlices(u8, &bytes, codes[row * 7 ..][0..7]);
            const price = priceOf(id);
            try std.testing.expectEqual(price != null, support.validAt(children[2], row));
            if (price) |unscaled| try std.testing.expectEqual(@as(i128, unscaled), std.mem.readInt(i128, prices[row * 16 ..][0..16], .little));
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
