//! Filtered record batches: every matching row is returned, the rows read are
//! in file order, and whole row groups and pages that cannot match are skipped.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

const predicate = zparq.predicate;

// The rows of support.fixtures.pruning (tools/fixtures.py, pruning_table).
const rows: i64 = 3000;

fn keyOf(id: i64) ?i32 {
    if ((id >= 1000 and id < 1100) or @mod(id, 9) == 0) return null;
    return @intCast(@mod(@divTrunc(id, 100), 40));
}

/// The list of row `id` in `tags`: null, or `len` elements whose first is `first`.
const Tags = struct { len: usize, first: i32 };

fn tagsOf(id: i64) ?Tags {
    if (@mod(id, 13) == 0) return null;
    if (@mod(id, 4) != 0) return .{ .len = 1, .first = @intCast(@mod(id, 3)) };
    return .{ .len = 2, .first = @intCast(id) };
}

/// Reads the ids of field 0 for every row the stream returns, in order.
fn readIds(allocator: std.mem.Allocator, reader: *const zparq.Reader, filter: []const predicate.Term) ![]i64 {
    var stream = try zparq.RecordBatchReader.init(allocator, reader, .{ .fields = &.{0}, .filter = filter, .max_rows = 500 });
    defer stream.deinit();
    var ids: std.ArrayList(i64) = .empty;
    errdefer ids.deinit(allocator);
    while (try stream.next()) |batch| {
        for (try batch.columns[0].values(i64)) |id| try ids.append(allocator, id);
    }
    return ids.toOwnedSlice(allocator);
}

/// Checks that `returned` is strictly increasing and contains every id of `wanted`.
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

fn idsWhere(allocator: std.mem.Allocator, comptime keep: fn (i64) bool) ![]i64 {
    var list: std.ArrayList(i64) = .empty;
    errdefer list.deinit(allocator);
    var id: i64 = 0;
    while (id < rows) : (id += 1) if (keep(id)) try list.append(allocator, id);
    return list.toOwnedSlice(allocator);
}

test "[failure] - [record batch]: the coverage check refuses a dropped, reordered, or repeated id" {
    try std.testing.expectError(error.TestUnexpectedResult, expectReturnedCovers(&.{ 1, 3 }, &.{ 1, 2, 3 }));
    try std.testing.expectError(error.TestUnexpectedResult, expectReturnedCovers(&.{ 1, 3, 2 }, &.{ 1, 2, 3 }));
    try std.testing.expectError(error.TestUnexpectedResult, expectReturnedCovers(&.{ 1, 2, 2, 3 }, &.{ 1, 2, 3 }));
    try expectReturnedCovers(&.{ 1, 2, 3 }, &.{ 1, 3 });
}

test "[integration] - [record batch]: a range on a sorted column returns every match and skips most pages" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = 250 }, .hi = .{ .signed = 349 } } } }};
    const returned = try readIds(gpa, &reader, &filter);
    defer gpa.free(returned);
    const wanted = try idsWhere(gpa, struct {
        fn keep(id: i64) bool {
            return id >= 250 and id <= 349;
        }
    }.keep);
    defer gpa.free(wanted);
    try expectReturnedCovers(returned, wanted);
    // The reader returns whole pages whose statistics overlap the range: 512 rows.
    try std.testing.expectEqual(@as(usize, 512), returned.len);
}

test "[integration] - [record batch]: a filter that no row group can satisfy reads nothing" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const none = [_]predicate.Term{.{ .field = 0, .op = .{ .eq = .{ .signed = 5000 } } }};
    const returned = try readIds(gpa, &reader, &none);
    defer gpa.free(returned);
    try std.testing.expectEqual(@as(usize, 0), returned.len);
    const below = [_]predicate.Term{.{ .field = 1, .op = .{ .eq = .{ .signed = 99 } } }};
    const low = try readIds(gpa, &reader, &below);
    defer gpa.free(low);
    try std.testing.expectEqual(@as(usize, 0), low.len);
}

test "[integration] - [record batch]: a row group the statistics rule out is not read" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = 2500 }, .hi = .{ .signed = 2600 } } } }};
    const returned = try readIds(gpa, &reader, &filter);
    defer gpa.free(returned);
    // Groups 0 and 1 hold ids below 2000, so only group 2 may return rows.
    try std.testing.expect(returned.len > 0 and returned[0] >= 2000);
    try std.testing.expectEqual(@as(usize, 512), returned.len);
    const wanted = try idsWhere(gpa, struct {
        fn keep(id: i64) bool {
            return id >= 2500 and id <= 2600;
        }
    }.keep);
    defer gpa.free(wanted);
    try expectReturnedCovers(returned, wanted);
}

test "[integration] - [record batch]: an equality on a column with nulls returns every match" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 1, .op = .{ .eq = .{ .signed = 5 } } }};
    const returned = try readIds(gpa, &reader, &filter);
    defer gpa.free(returned);
    const wanted = try idsWhere(gpa, struct {
        fn keep(id: i64) bool {
            const key = keyOf(id) orelse return false;
            return key == 5;
        }
    }.keep);
    defer gpa.free(wanted);
    try expectReturnedCovers(returned, wanted);
    // Only group 0's statistics reach key 5, so the whole group is read: 1000 rows.
    try std.testing.expectEqual(@as(usize, 1000), returned.len);
}

test "[integration] - [record batch]: is_null keeps the all-null run of a column" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 1, .op = .is_null }};
    const returned = try readIds(gpa, &reader, &filter);
    defer gpa.free(returned);
    const wanted = try idsWhere(gpa, struct {
        fn keep(id: i64) bool {
            return keyOf(id) == null;
        }
    }.keep);
    defer gpa.free(wanted);
    try expectReturnedCovers(returned, wanted);
}

test "[integration] - [record batch]: a conjunction returns every row that all of its terms allow" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{
        .{ .field = 0, .op = .{ .ge = .{ .signed = 1500 } } },
        .{ .field = 1, .op = .{ .between = .{ .lo = .{ .signed = 3 }, .hi = .{ .signed = 7 } } } },
    };
    const returned = try readIds(gpa, &reader, &filter);
    defer gpa.free(returned);
    const wanted = try idsWhere(gpa, struct {
        fn keep(id: i64) bool {
            const key = keyOf(id) orelse return false;
            return id >= 1500 and key >= 3 and key <= 7;
        }
    }.keep);
    defer gpa.free(wanted);
    try expectReturnedCovers(returned, wanted);
    // No row with an id of 1500 or more has a key from 3 to 7, so every page is skipped.
    try std.testing.expectEqual(@as(usize, 0), returned.len);
}

test "[integration] - [record batch]: flat and nested columns stay aligned with the filtered rows" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 1, .op = .{ .eq = .{ .signed = 12 } } }};
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 0, 2, 3 }, .filter = &filter, .max_rows = 300 });
    defer stream.deinit();
    var returned: std.ArrayList(i64) = .empty;
    defer returned.deinit(gpa);
    while (try stream.next()) |batch| {
        try std.testing.expectEqual(batch.rows, batch.columns[0].len);
        try std.testing.expectEqual(batch.rows, batch.columns[1].len);
        try std.testing.expectEqual(batch.rows, batch.columns[2].len);
        var lists = try batch.columns[2].batch.listView(gpa);
        defer lists.deinit(gpa);
        const elements = try batch.columns[2].batch.values(i32);
        const ids = try batch.columns[0].values(i64);
        for (0..batch.rows) |row| {
            const name = batch.columns[1].byteArray(row);
            try std.testing.expectEqual(ids[row], try std.fmt.parseInt(i64, name[1..], 10));
            try returned.append(gpa, ids[row]);
            const expected = tagsOf(ids[row]);
            try std.testing.expectEqual(expected == null, lists.isNull(row));
            if (expected) |tags| {
                const slots = lists.slots(row);
                try std.testing.expectEqual(tags.len, slots.end - slots.start);
                try std.testing.expectEqual(tags.first, elements[slots.start]);
            }
        }
    }
    const wanted = try idsWhere(gpa, struct {
        fn keep(id: i64) bool {
            return keyOf(id) != null and keyOf(id).? == 12;
        }
    }.keep);
    defer gpa.free(wanted);
    try expectReturnedCovers(returned.items, wanted);
}

test "[integration] - [record batch]: a column the filter does not select is still pruned" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = 250 }, .hi = .{ .signed = 349 } } } }};
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{2}, .filter = &filter, .max_rows = 500 });
    defer stream.deinit();
    var names: std.ArrayList(i64) = .empty;
    defer names.deinit(gpa);
    while (try stream.next()) |batch| {
        for (0..batch.rows) |row| {
            const name = batch.columns[0].byteArray(row);
            try names.append(gpa, try std.fmt.parseInt(i64, name[1..], 10));
        }
    }
    for (250..350) |id| try std.testing.expect(std.mem.indexOfScalar(i64, names.items, @intCast(id)) != null);
    // The filter on field 0 skips the same pages as the range test, so the same 512 rows.
    try std.testing.expectEqual(@as(usize, 512), names.items.len);
}

/// A quiet NaN with the sign bit set, as Python writes `-float("nan")`.
const negative_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0000));

/// The twelve doubles of `support.fixtures.float_order`, in row groups of four.
/// Group 1 holds only NaN, and each NaN is one of the bit patterns named here.
const float_order_values = [_]f64{
    -std.math.inf(f64), -0.0,              std.math.nan(f64), 1.0,
    std.math.nan(f64),  negative_nan,      std.math.nan(f64), std.math.nan(f64),
    0.0,                std.math.inf(f64), std.math.nan(f64), 2.0,
};

/// Writes `float_order_values` through the zparq writer as IEEE 754 total order,
/// with pages of two rows so that the page index takes part.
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
    // Group 1 is all NaN and is skipped by its statistics. Group 0 ends at 1.0,
    // and only the last page of group 2 holds a value above 2.0.
    const above = [_]predicate.Term{.{ .field = field, .op = .{ .gt = .{ .float = 2.0 } } }};
    const above_ids = try readIds(gpa, &reader, &above);
    defer gpa.free(above_ids);
    try std.testing.expectEqualSlices(i64, &.{ 8, 9 }, above_ids);
    // -0.0 and +0.0 are equal, so both zeros match and their pages stay.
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
    // tools/fixtures.py writes float_order.parquet with TYPE_ORDER: the NaN-only
    // group has no bounds, and the zero bound of group 2 is -0.0.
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
    // plain_crc.parquet has no statistics, so no predicate may skip its rows.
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
    // flat_plain fields: b (bool), i32, i64, f32, f64, s (string), flba.
    const boolean_eq = [_]predicate.Term{.{ .field = 0, .op = .{ .eq = .{ .signed = 1 } } }};
    try std.testing.expectError(error.UnsupportedPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &boolean_eq }));
    const kind = [_]predicate.Term{.{ .field = 1, .op = .{ .eq = .{ .unsigned = 1 << 31 } } }};
    try std.testing.expectError(error.InvalidPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &kind }));
    const nan = [_]predicate.Term{.{ .field = 4, .op = .{ .lt = .{ .float = std.math.nan(f64) } } }};
    try std.testing.expectError(error.UnsupportedPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &nan }));
    const missing = [_]predicate.Term{.{ .field = 99, .op = .is_null }};
    try std.testing.expectError(error.ColumnOutOfRange, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &missing }));
    // is_not_null has no literal, so it is accepted on any leaf type, including booleans.
    const boolean_null = [_]predicate.Term{.{ .field = 0, .op = .is_not_null }};
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &boolean_null });
    stream.deinit();
}

test "[failure] - [record batch]: a repeated field cannot be filtered" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const tags = [_]predicate.Term{.{ .field = 3, .op = .is_null }};
    try std.testing.expectError(error.UnsupportedPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &tags }));
}

/// Reads a zigzag varint of the compact protocol at `bytes[at.*]` and moves past it.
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

/// The OffsetIndex locations of leaf `column` in row group 0.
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

    // Find a page k of `tags` (leaf 3) whose rows hold the first row of an `id`
    // page (leaf 0) after their own first row, so a range from that `id` page
    // seeks into page k and drops rows of it.
    var original = try zparq.openBuffer(gpa, file, .{});
    const tags = try locationsOf(&original, &buffer, 3);
    defer gpa.free(tags);
    const ids = try locationsOf(&original, &buffer, 0);
    defer gpa.free(ids);
    const group_rows: i64 = original.metadata.row_groups[0].num_rows;
    original.deinit();
    var target: ?struct { page: usize, start: i64 } = null;
    search: for (1..tags.len) |k| {
        const end = if (k + 1 < tags.len) tags[k + 1].first_row else group_rows;
        for (ids) |id_page| if (id_page.first_row > tags[k].first_row and id_page.first_row < end) {
            target = .{ .page = k, .start = id_page.first_row };
            break :search;
        };
    }
    const found = target orelse return error.TestUnexpectedResult;

    // Page k is an uncompressed v1 data page. Its header begins with fields 1
    // to 3 (type, uncompressed size, compressed size) as zigzag varints, so the
    // payload is the page's last `compressed size` bytes. The payload begins
    // with the repetition levels: a 4-byte length, then the hybrid runs. Setting
    // the first level to 1 makes the page begin inside a record.
    const location = tags[found.page];
    const page_start: usize = @intCast(location.offset);
    const page = file[page_start..][0..@intCast(location.compressed_size)];
    var at: usize = 1;
    _ = try readZigzag(page, &at);
    at += 1;
    _ = try readZigzag(page, &at);
    at += 1;
    const payload_len: usize = @intCast(try readZigzag(page, &at));
    var levels = page.len - payload_len + 4;
    var header: u64 = 0;
    var shift: u6 = 0;
    while (true) : (shift += 7) {
        const byte = page[levels];
        levels += 1;
        header |= @as(u64, byte & 0x7f) << shift;
        if (byte & 0x80 == 0) break;
    }
    // An RLE run's value byte follows its header; a bit-packed run's first
    // byte holds the first level in its low bit (bit width 1).
    if (header & 1 == 0) page[levels] = 1 else page[levels] |= 1;

    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .ge = .{ .signed = found.start } } }};
    const result = blk: {
        var stream = zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 0, 3 }, .filter = &filter }) catch |err| break :blk err;
        defer stream.deinit();
        while (stream.next() catch |err| break :blk err) |_| {}
        break :blk error.TestUnexpectedResult;
    };
    try std.testing.expectEqual(error.CorruptPage, result);
}

/// The Thrift compact encoding of `value` (a zigzag varint), as the index bytes hold it.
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

    // Replace the second page offset of `id` (leaf 0) with the offset of a page
    // of the next chunk, which has the same encoded length. The index stays
    // well formed, but the page lies past the end of its own chunk.
    var original = try zparq.openBuffer(gpa, file, .{});
    const declared = (try original.chunkSpan(0, 0)).declared;
    const index_span = original.metadata.row_groups[0].columns[0].offset_index.?;
    const ids = try locationsOf(&original, &buffer, 0);
    defer gpa.free(ids);
    const next = try locationsOf(&original, &buffer, 1);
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
    const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .ge = .{ .signed = ids[1].first_row + 1 } } }};
    try std.testing.expectError(error.InvalidMetadata, zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .filter = &filter, .max_rows = 500 }));
}

test "[failure] - [record batch]: a filtered range refuses a repeated page whose index row is wrong" {
    const file = try gpa.dupe(u8, support.fixtures.pruning);
    defer gpa.free(file);
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(gpa);

    // Move the first row of page 1 of `tags` (leaf 3, a list) back by one row
    // in its OffsetIndex. The index stays sorted and inside the chunk, but the
    // page holds the records its own index does not count, so a range that
    // starts at the page's first row must be refused rather than shifted.
    var original = try zparq.openBuffer(gpa, file, .{});
    const index_span = original.metadata.row_groups[0].columns[3].offset_index.?;
    const tags = try locationsOf(&original, &buffer, 3);
    defer gpa.free(tags);
    original.deinit();
    const location = tags[1];
    const index_at: usize = @intCast(index_span.offset);
    const index_bytes = file[index_at..][0..@intCast(index_span.length)];

    // A PageLocation is a struct of offset, compressed size and first row, so its
    // encoded form is the three fields between the struct's field headers and stop byte.
    var offset_buf: [10]u8 = undefined;
    var size_buf: [10]u8 = undefined;
    var old_buf: [10]u8 = undefined;
    var new_buf: [10]u8 = undefined;
    const offset_bytes = zigzagBytes(location.offset, &offset_buf);
    const size_bytes = zigzagBytes(location.compressed_size, &size_buf);
    const old_bytes = zigzagBytes(location.first_row, &old_buf);
    const pattern = try std.mem.concat(gpa, u8, &.{ &[_]u8{0x16}, offset_bytes, &[_]u8{0x15}, size_bytes, &[_]u8{0x16}, old_bytes, &[_]u8{0x00} });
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
        var stream = zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 0, 3 }, .filter = &filter, .max_rows = 500 }) catch |err| break :blk err;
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

test "[integration] - [record batch]: le and gt terms return every match of a nullable column" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.pruning, .{});
    defer reader.deinit();
    const low = [_]predicate.Term{.{ .field = 1, .op = .{ .le = .{ .signed = 2 } } }};
    const returned_low = try readIds(gpa, &reader, &low);
    defer gpa.free(returned_low);
    const wanted_low = try idsWhere(gpa, struct {
        fn keep(id: i64) bool {
            const key = keyOf(id) orelse return false;
            return key <= 2;
        }
    }.keep);
    defer gpa.free(wanted_low);
    try expectReturnedCovers(returned_low, wanted_low);
    // Only group 0 has key statistics that reach 2; its pages that do reach it hold 576 rows.
    try std.testing.expectEqual(@as(usize, 576), returned_low.len);

    const high = [_]predicate.Term{.{ .field = 1, .op = .{ .gt = .{ .signed = 37 } } }};
    const returned_high = try readIds(gpa, &reader, &high);
    defer gpa.free(returned_high);
    const wanted_high = try idsWhere(gpa, struct {
        fn keep(id: i64) bool {
            const key = keyOf(id) orelse return false;
            return key > 37;
        }
    }.keep);
    defer gpa.free(wanted_high);
    try expectReturnedCovers(returned_high, wanted_high);
    // No key exceeds 37, so every page is skipped.
    try std.testing.expectEqual(@as(usize, 0), returned_high.len);
}

test "[failure] - [record batch]: le and gt terms refuse NaN and literals of the wrong kind" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    // flat_plain fields: b (bool), i32, i64, f32, f64, s (string), flba.
    const nan_le = [_]predicate.Term{.{ .field = 4, .op = .{ .le = .{ .float = std.math.nan(f64) } } }};
    try std.testing.expectError(error.UnsupportedPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &nan_le }));
    const nan_gt = [_]predicate.Term{.{ .field = 3, .op = .{ .gt = .{ .float = std.math.nan(f64) } } }};
    try std.testing.expectError(error.UnsupportedPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &nan_gt }));
    const unsigned_gt = [_]predicate.Term{.{ .field = 1, .op = .{ .gt = .{ .unsigned = 1 << 31 } } }};
    try std.testing.expectError(error.InvalidPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &unsigned_gt }));
    const float_le = [_]predicate.Term{.{ .field = 2, .op = .{ .le = .{ .float = 1.0 } } }};
    try std.testing.expectError(error.InvalidPredicate, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &float_le }));
}

test "[integration] - [record batch]: a literal of the other sign prunes by the bounds" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.logical_types, .{});
    defer reader.deinit();
    // No row of u32 exceeds 4294967295, and none of i16 exceeds 32767, so each
    // row group's maximum rules the filter out and nothing is read.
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
    // The id leaf reads from its chunk start, so the rows before each range are dropped as records.
    for (reader.metadata.row_groups) |*group| group.columns[0].offset_index = null;
    const filter = [_]predicate.Term{.{ .field = 1, .op = .{ .eq = .{ .signed = 28 } } }};
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 0, 3 }, .filter = &filter, .max_rows = 300 });
    defer stream.deinit();
    var returned: std.ArrayList(i64) = .empty;
    defer returned.deinit(gpa);
    while (try stream.next()) |batch| {
        var lists = try batch.columns[1].batch.listView(gpa);
        defer lists.deinit(gpa);
        const elements = try batch.columns[1].batch.values(i32);
        const ids = try batch.columns[0].values(i64);
        for (0..batch.rows) |row| {
            try returned.append(gpa, ids[row]);
            const expected = tagsOf(ids[row]);
            try std.testing.expectEqual(expected == null, lists.isNull(row));
            if (expected) |tags| {
                const slots = lists.slots(row);
                try std.testing.expectEqual(tags.len, slots.end - slots.start);
                try std.testing.expectEqual(tags.first, elements[slots.start]);
            }
        }
    }
    const wanted = try idsWhere(gpa, struct {
        fn keep(id: i64) bool {
            const key = keyOf(id) orelse return false;
            return key == 28;
        }
    }.keep);
    defer gpa.free(wanted);
    try expectReturnedCovers(returned.items, wanted);
    try std.testing.expectEqual(@as(usize, 424), returned.items.len);
}

// The rows of support.fixtures.case_dictionary (tools/fixtures.py,
// case_dictionary_table): 64 sorted ids, a 7-byte code with a dictionary, and a
// decimal(7, 3) price stored in 4 bytes.
const case_rows = 64;

fn codeOf(id: usize) ?[7]u8 {
    if (id % 9 == 4) return null;
    return @splat(@intCast('A' + id % 5));
}

fn priceOf(id: usize) ?i32 {
    if (id % 6 == 5) return null;
    return @as(i32, @intCast(37 * id)) - 900;
}

/// Reads `reader` as Arrow arrays with `filter`, checks every returned row's
/// code and price against its recipe, and returns the ids in order.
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
            // A decimal128 is the unscaled value, 16 bytes little-endian.
            if (price) |unscaled| try std.testing.expectEqual(@as(i128, unscaled), std.mem.readInt(i128, prices[row * 16 ..][0..16], .little));
        }
    }
    return ids.toOwnedSlice(gpa);
}

/// Checks the dictionary FLBA(7) codes read whole against their recipe.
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
        // The page index of `id` leaves the pages around rows 40 to 50, and the
        // dictionary chunk of `code` is read from its first kept page on.
        const filter = [_]predicate.Term{.{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = 40 }, .hi = .{ .signed = 50 } } } }};
        const kept = try readCaseRows(reader, &filter);
        defer gpa.free(kept);
        var wanted: [11]i64 = undefined;
        for (&wanted, 40..) |*id, value| id.* = @intCast(value);
        try expectReturnedCovers(kept, &wanted);
        try std.testing.expect(kept.len < case_rows and kept[0] > 0);
    }
}
