//! Rows read by range: any rows of any row groups, in any order, from one open stream.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

const RowRange = zparq.RowRange;
const group_rows = 300;
const groups = 2;

/// `id`, a required INT64; `name`, an optional string; `list`, an optional list of optional
/// INT32; and `point.x`, an optional DOUBLE in an optional struct.
const schema = [_]zparq.metadata.SchemaNode{
    .{ .name = "schema", .num_children = 4 },
    .{ .name = "id", .repetition = .required, .physical_type = .int64 },
    .{ .name = "name", .repetition = .optional, .physical_type = .byte_array, .logical_type = .string },
    .{ .name = "list", .repetition = .optional, .num_children = 1, .logical_type = .list },
    .{ .name = "list", .repetition = .repeated, .num_children = 1 },
    .{ .name = "element", .repetition = .optional, .physical_type = .int32 },
    .{ .name = "point", .repetition = .optional, .num_children = 1 },
    .{ .name = "x", .repetition = .optional, .physical_type = .double },
};

// What each row holds, by its number in the file.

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

/// Adds one entry to `batch`: its levels, and a value slot when `value` is given.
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

/// The file of `groups` row groups of `group_rows` rows each. The caller frees it.
fn writeFile(options: zparq.writer.WriterOptions) ![]u8 {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const leaves = try zparq.metadata.buildColumns(arena.allocator(), &schema, .{});
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, options);
    defer writer.deinit();
    for (0..groups) |group| {
        try writer.beginRowGroup(group_rows);
        for (leaves, 0..) |leaf, column| {
            var batch: zparq.ColumnChunk = .{ .physical_type = leaf.physical_type, .max_definition_level = leaf.max_definition_level, .max_repetition_level = leaf.max_repetition_level, .element_definition_level = leaf.element_definition_level };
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

/// Checks that `batch` holds the rows from `first` on.
fn expectRows(batch: *const zparq.RecordBatch, first: usize) !void {
    var rows: [groups * group_rows]usize = undefined;
    for (rows[0..batch.rows], first..) |*row, number| row.* = number;
    try expectListed(batch, rows[0..batch.rows]);
}

/// Checks that `batch` holds the rows `numbers`.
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

/// The string at `index` of a string array, or of a dictionary array of strings.
fn stringAt(array: *const zparq.arrow.Array, index: usize) []const u8 {
    var values = array;
    var at = @as(usize, @intCast(array.offset)) + index;
    if (array.dictionary) |dictionary| {
        const indices: [*]align(1) const i32 = @ptrCast(array.buffers.?[1].?);
        at = @as(usize, @intCast(dictionary.offset)) + @as(usize, @intCast(indices[at]));
        values = dictionary;
    }
    const offsets: [*]align(1) const i32 = @ptrCast(values.buffers.?[1].?);
    const bytes: [*]const u8 = @ptrCast(values.buffers.?[2] orelse return "");
    return bytes[@intCast(offsets[at])..@intCast(offsets[at + 1])];
}

/// Checks the `id`, `name`, and `point.x` children of an Arrow batch of the rows
/// `numbers`, and the elements of `list`.
fn expectArray(array: *const zparq.arrow.Array, numbers: []const usize) !void {
    try std.testing.expectEqual(numbers.len, @as(usize, @intCast(array.length)));
    const id = array.children.?[0];
    const name = array.children.?[1];
    const point = array.children.?[3];
    const x = point.children.?[0];
    const ids: [*]align(1) const i64 = @ptrCast(id.buffers.?[1].?);
    const xs: [*]align(1) const f64 = @ptrCast(x.buffers.?[1].?);
    const list = array.children.?[2];
    const element = list.children.?[0];
    const ends: [*]align(1) const i32 = @ptrCast(list.buffers.?[1].?);
    for (numbers, 0..) |row, i| {
        const slot = @as(usize, @intCast(list.offset)) + i;
        try std.testing.expectEqual(lengthOf(row) != null, support.validAt(list, slot));
        try std.testing.expectEqual(lengthOf(row) orelse 0, @as(usize, @intCast(ends[slot + 1] - ends[slot])));
        for (0..lengthOf(row) orelse 0) |k| {
            const place = @as(usize, @intCast(element.offset + ends[slot])) + k;
            try std.testing.expectEqual(elementOf(row, k) != null, support.validAt(element, place));
            const values: [*]align(1) const i32 = @ptrCast(element.buffers.?[1].?);
            if (elementOf(row, k)) |value| try std.testing.expectEqual(value, values[place]);
        }
        try std.testing.expectEqual(@as(i64, @intCast(row)), ids[@as(usize, @intCast(id.offset)) + i]);
        try std.testing.expectEqual(nameOf(row) != null, support.validAt(name, @as(usize, @intCast(name.offset)) + i));
        if (nameOf(row)) |text| try std.testing.expectEqualStrings(text, stringAt(name, i));
        const at = @as(usize, @intCast(x.offset)) + i;
        const present = support.validAt(point, @as(usize, @intCast(point.offset)) + i) and support.validAt(x, at);
        try std.testing.expectEqual(xOf(row) != null, present);
        if (present) try std.testing.expectEqual(xOf(row).?, xs[at]);
    }
}

/// Checks that the last batch of `stream` names the `rows` rows from `first` on.
fn expectRange(stream: *const zparq.RecordBatchReader, first: usize, rows: usize) !void {
    const start = first % group_rows;
    try std.testing.expectEqual(RowRange{ .group = first / group_rows, .start = start, .end = start + rows }, stream.batchRange());
}

/// The page and encoding settings that ranges are read under.
const layouts = [_]zparq.writer.WriterOptions{
    .{ .max_page_rows = 20, .compression = .uncompressed },
    .{ .max_page_rows = 64, .page_version = .v2, .compression = .zstd, .dictionary = .all },
    .{ .max_page_rows = 1000, .dictionary = .all, .compression = .snappy },
    .{ .max_page_rows = 33, .compression = .uncompressed, .dictionary = .all, .max_dictionary_page_bytes = 200, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_byte_array, .float = .byte_stream_split } },
    // Without a page index every range is found by reading the chunk from its start.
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
            var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{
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
                    // Most ranges follow the one before closely, as a caller that walks a file asks.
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

/// Reads what is left of `stream`, which must be the rows of `ranges`. A batch lies in one
/// range or, with `gather`, in ranges of a group that follow each other, and has `max_rows`
/// rows unless they end before. Now and then the reads stop early.
fn expectSelected(stream: *zparq.RecordBatchReader, ranges: []const RowRange, gather: bool, max_rows: ?usize, random: std.Random) !void {
    var numbers: std.ArrayList(usize) = .empty;
    defer numbers.deinit(gpa);
    const arrays = random.boolean();
    const leaves_early = random.uintLessThan(u8, 5) == 0;
    var next: usize = 0;
    while (next < ranges.len) {
        // The rows that batches may hold together.
        numbers.clearRetainingCapacity();
        while (next < ranges.len) : (next += 1) {
            const range = ranges[next];
            const base = range.group * group_rows;
            const last = numbers.getLastOrNull();
            if (last != null and range.group != last.? / group_rows) break;
            // An empty range holds no row to end a batch at.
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
                try expectArray(&array, left[0..rows]);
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
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &filter, .rows = &.{ .{ .group = 0, .start = 0, .end = 97 }, .{ .group = 0, .start = 102, .end = 300 }, .{ .group = 1, .start = 0, .end = 300 } } });
    defer stream.deinit();
    for (0..2) |_| {
        // The pages of rows 90 to 109 may match, and the ranges leave out rows 97 to 101.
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
    // Ranges that touch stay apart, unless they are gathered.
    for ([_]bool{ false, true }) |gather| {
        var touching = try zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &filter, .gather = gather, .rows = &.{ .{ .group = 0, .start = 92, .end = 95 }, .{ .group = 0, .start = 95, .end = 99 } } });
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
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .rows = &good });
    defer stream.deinit();
    for ([_]Case{
        .{ .range = .{ .group = groups, .start = 0, .end = 1 }, .err = error.RowGroupOutOfRange },
        .{ .range = .{ .group = 0, .start = 0, .end = group_rows + 1 }, .err = error.RowOutOfRange },
        .{ .range = .{ .group = 0, .start = 9, .end = 8 }, .err = error.RowOutOfRange },
    }) |case| {
        try std.testing.expectError(case.err, stream.selectRows(&.{ good[0], case.range }));
        try std.testing.expectError(case.err, zparq.RecordBatchReader.init(gpa, &reader, .{ .rows = &.{case.range} }));
    }
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .rows = &good, .row_groups = &.{0} }));
    const batch = (try stream.next()).?;
    try std.testing.expectEqual(@as(usize, 4), batch.rows);
    try expectRows(batch, group_rows + 5);
}

/// Overwrites the pages of every chunk of row group 0 that start at a row in `from..to`,
/// and the dictionary pages when `dictionaries` is set.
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
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .rows = &.{.{ .group = 0, .start = 2, .end = 4 }} });
    defer stream.deinit();
    try expectRows((try stream.next()).?, 2);
    // The first page of the flat columns, rows 0 to 49, is gone, and so is every
    // dictionary. The list's pages end earlier, so its later pages are kept.
    try destroyPages(&reader, bytes, 0, 1, true);
    for ([_][2]u64{ .{ 4, 5 }, .{ 6, 9 }, .{ 9, 9 }, .{ 9, 12 } }) |rows| {
        try stream.selectRows(&.{.{ .group = 0, .start = rows[0], .end = rows[1] }});
        if (rows[0] < rows[1]) try expectRows((try stream.next()).?, @intCast(rows[0]));
        try std.testing.expectEqual(null, try stream.next());
    }
    // Another page needs the dictionary, which the stream still holds.
    try stream.selectRows(&.{.{ .group = 0, .start = 120, .end = 130 }});
    try expectRows((try stream.next()).?, 120);
    // Rows before the last ones read need their page again, which is gone.
    try stream.selectRows(&.{.{ .group = 0, .start = 0, .end = 3 }});
    try std.testing.expect(std.meta.isError(stream.next()));
    // The stream works again elsewhere after the failure.
    try stream.selectRows(&.{.{ .group = 1, .start = 7, .end = 8 }});
    try expectRows((try stream.next()).?, group_rows + 7);
}

test "[unit] - [row ranges]: gathered rows share a batch, and pages without them are not read" {
    const bytes = try writeFile(.{ .max_page_rows = 50, .dictionary = .all, .compression = .zstd });
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    try destroyPages(&reader, bytes, 50, 200, false);
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .gather = true, .rows = &.{ .{ .group = 0, .start = 3, .end = 6 }, .{ .group = 0, .start = 20, .end = 21 }, .{ .group = 0, .start = 260, .end = 262 }, .{ .group = 1, .start = 9, .end = 10 } } });
    defer stream.deinit();
    try expectListed((try stream.next()).?, &.{ 3, 4, 5, 20, 260, 261 });
    try std.testing.expectEqual(RowRange{ .group = 0, .start = 3, .end = 262 }, stream.batchRange());
    try expectListed((try stream.next()).?, &.{group_rows + 9});
    try std.testing.expectEqual(null, try stream.next());
    // The pages between the ranges are gone.
    try stream.selectRows(&.{.{ .group = 0, .start = 60, .end = 61 }});
    try std.testing.expect(std.meta.isError(stream.next()));
}

fn rangesOnce(allocator: std.mem.Allocator, bytes: []const u8) !void {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .rows = &.{.{ .group = 0, .start = 100, .end = 110 }} });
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
    // `x` is a quarter of the row, so 100.0 to 101.0 is in rows 400 to 404: pages 40 of 60.
    const filter = [_]zparq.predicate.Term{.{ .column = x, .op = .{ .between = .{ .lo = .{ .float = 100 }, .hi = .{ .float = 101 } } } }};
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &filter });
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
    }) |case| try std.testing.expectError(case.err, zparq.RecordBatchReader.init(gpa, &reader, .{ .filter = &.{case.term} }));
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
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = 70 });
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
    for ([_]usize{ 1, 37, groups * group_rows }) |max_rows| {
        var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = max_rows });
        defer stream.deinit();
        var row: usize = 0;
        while (try stream.nextArray()) |next| {
            var array = next;
            defer array.release.?(&array);
            const list = array.children.?[2];
            const elements = list.children.?[0];
            const offsets: [*]const i32 = @ptrCast(@alignCast(list.buffers.?[1].?));
            const values: [*]const i32 = @ptrCast(@alignCast(elements.buffers.?[1].?));
            var at: usize = 0;
            var nulls: i64 = 0;
            for (0..@intCast(array.length)) |i| {
                try std.testing.expectEqual(lengthOf(row + i) != null, support.validAt(list, i));
                try std.testing.expectEqual(@as(i32, @intCast(at)), offsets[i]);
                for (0..lengthOf(row + i) orelse 0) |k| {
                    const element = elementOf(row + i, k);
                    try std.testing.expectEqual(element != null, support.validAt(elements, at));
                    try std.testing.expectEqual(element orelse 0, values[at]);
                    nulls += @intFromBool(element == null);
                    at += 1;
                }
            }
            try std.testing.expectEqual(@as(i64, @intCast(at)), elements.length);
            try std.testing.expectEqual(nulls, elements.null_count);
            // The stream keeps the level buffers for the entries that come next.
            try std.testing.expect(stream.leaves[2].pages.batch.def_levels.capacity >= at);
            row += @intCast(array.length);
        }
        try std.testing.expectEqual(@as(usize, groups * group_rows), row);
    }
}
