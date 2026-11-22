//! Dictionary output of byte-array fields: the same values as plain output,
//! the dictionary contract of each batch, the Arrow export and its lifetimes,
//! and the options that refuse a field.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

const Arrow = zparq.arrow;

/// Appends the canonical form of every row of `view`: a 0 byte for a null, or
/// a 1 byte, the u32 length, and the bytes of the value.
fn appendRows(list: *std.ArrayList(u8), allocator: std.mem.Allocator, view: zparq.ColumnView) !void {
    for (0..view.len) |index| {
        if (view.isNull(index)) {
            try list.append(allocator, 0);
            continue;
        }
        const value = view.byteArray(index);
        try list.append(allocator, 1);
        try list.appendSlice(allocator, &std.mem.toBytes(@as(u32, @intCast(value.len))));
        try list.appendSlice(allocator, value);
    }
}

/// Checks the dictionary contract of one view: every index names an entry, and
/// every entry is named by a value of the view, so the dictionary holds what
/// the view references and nothing else.
fn expectDictionaryView(view: zparq.ColumnView) !void {
    const indices = view.indices() orelse return error.TestExpectedEqual;
    const dictionary = view.dictionary() orelse return error.TestExpectedEqual;
    const entries = dictionary.offsets.len - 1;
    try std.testing.expect(entries >= 1);
    const seen = try gpa.alloc(bool, entries);
    defer gpa.free(seen);
    @memset(seen, false);
    var valid: usize = 0;
    for (indices, 0..) |index, row| {
        if (view.isNull(row)) continue;
        try std.testing.expect(index < entries);
        seen[index] = true;
        valid += 1;
    }
    if (valid == 0) {
        try std.testing.expectEqual(@as(usize, 1), entries);
        return;
    }
    for (seen) |used| try std.testing.expect(used);
}

/// The output charge of a dictionary view, as the stream counts it for a flat
/// byte-array leaf: per row 4 bytes for the entry, 5 for the slot (offset and
/// validity), and 4 for the index, plus the length of each value. The stream
/// adds 4 bytes per byte-array leaf to every batch.
fn dictionaryCharge(view: zparq.ColumnView) usize {
    var cost: usize = 0;
    for (0..view.len) |row| {
        cost += 13;
        if (!view.isNull(row)) cost += view.byteArray(row).len;
    }
    return cost;
}

/// Reads `fields` of `bytes` as plain values and again with `dictionary_fields`
/// in dictionary form, at several row and byte limits, and expects the same rows
/// from both, each dictionary view keeping its contract and each batch its
/// output limit. `dictionary_fields` are the first fields of `fields`.
fn expectDictionaryMatchesPlain(bytes: []const u8, comptime fields: []const usize, comptime dictionary_fields: []const usize) !void {
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    const limits = [_]struct { rows: usize, bytes: usize }{
        .{ .rows = 65_536, .bytes = 8 * 1024 * 1024 },
        .{ .rows = 37, .bytes = 8 * 1024 * 1024 },
        .{ .rows = 3, .bytes = 8 * 1024 * 1024 },
        .{ .rows = 65_536, .bytes = 2048 },
    };
    for (limits) |limit| {
        var plain: [fields.len]std.ArrayList(u8) = @splat(.empty);
        var dict: [fields.len]std.ArrayList(u8) = @splat(.empty);
        defer for (&plain, &dict) |*p, *d| {
            p.deinit(gpa);
            d.deinit(gpa);
        };
        var plain_stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = fields, .max_rows = limit.rows, .max_output_bytes = limit.bytes });
        defer plain_stream.deinit();
        while (try plain_stream.next()) |batch| {
            for (batch.columns, &plain) |view, *list| try appendRows(list, gpa, view);
        }
        var dict_stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = fields, .max_rows = limit.rows, .max_output_bytes = limit.bytes, .dictionary_fields = dictionary_fields });
        defer dict_stream.deinit();
        while (try dict_stream.next()) |batch| {
            var charge: usize = 4 * dictionary_fields.len;
            for (batch.columns, &dict, 0..) |view, *list, field| {
                try std.testing.expect(view.batch.dictionary == (field < dictionary_fields.len));
                if (view.batch.dictionary) try expectDictionaryView(view);
                charge += if (view.batch.dictionary) dictionaryCharge(view) else 0;
                try appendRows(list, gpa, view);
            }
            try std.testing.expect(charge <= limit.bytes);
        }
        for (&plain, &dict) |*p, *d| try std.testing.expectEqualSlices(u8, p.items, d.items);
    }
}

test "[unit] - [dictionary output]: dictionary views carry the plain values in row order" {
    try expectDictionaryMatchesPlain(support.fixtures.dictionary_fallback, &.{ 0, 1, 2 }, &.{ 0, 1, 2 });
}

test "[unit] - [dictionary output]: strings stored in the delta encodings become the same dictionary rows" {
    // The flat fixtures' field 5 is a nullable string column; these two store it
    // as DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY.
    try expectDictionaryMatchesPlain(support.fixtures.delta_length_byte_array, &.{5}, &.{5});
    try expectDictionaryMatchesPlain(support.fixtures.delta_byte_array, &.{5}, &.{5});
}

test "[unit] - [dictionary output]: a field refused by the options is a named error" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .dictionary_fields = &.{ 0, 0 } }));
    try std.testing.expectError(error.ColumnOutOfRange, zparq.RecordBatchReader.init(gpa, &reader, .{ .dictionary_fields = &.{9} }));
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{1}, .dictionary_fields = &.{0} }));
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .dictionary_fields = &.{0}, .max_rows = std.math.maxInt(i32) + 1 }));
    // An int32 field and a list of strings are not dictionary-capable.
    try std.testing.expectError(error.DictionaryUnsupported, zparq.RecordBatchReader.init(gpa, &reader, .{ .dictionary_fields = &.{3} }));
    var nested = try zparq.openBuffer(gpa, support.fixtures.nested_strings, .{});
    defer nested.deinit();
    try std.testing.expectError(error.DictionaryUnsupported, zparq.RecordBatchReader.init(gpa, &nested, .{ .dictionary_fields = &.{0} }));
}

test "[unit] - [dictionary output]: the exported schema is an int32 index over the value type" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .dictionary_fields = &.{ 0, 2 } });
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    const children = schema.children.?[0..@intCast(schema.n_children)];
    try std.testing.expectEqualStrings("i", std.mem.span(children[0].format.?));
    try std.testing.expectEqualStrings("u", std.mem.span(children[0].dictionary.?.format.?));
    try std.testing.expectEqualStrings("u", std.mem.span(children[1].format.?));
    try std.testing.expect(children[1].dictionary == null);
    try std.testing.expectEqualStrings("i", std.mem.span(children[2].format.?));
    try std.testing.expectEqualStrings("z", std.mem.span(children[2].dictionary.?.format.?));
}

/// Appends the canonical form of one exported child, the same form as
/// `appendRows`: a dictionary child through its indices and dictionary, a
/// plain child through its offsets and bytes.
fn appendExported(list: *std.ArrayList(u8), allocator: std.mem.Allocator, schema: *const Arrow.Schema, array: *const Arrow.Array) !void {
    const length: usize = @intCast(array.length);
    const validity: ?[*]const u8 = if (array.n_buffers > 0 and array.buffers.?[0] != null) @ptrCast(array.buffers.?[0]) else null;
    for (0..length) |row| {
        const valid = if (validity) |bits| (bits[row >> 3] >> @intCast(row & 7)) & 1 == 1 else true;
        if (!valid) {
            try list.append(allocator, 0);
            continue;
        }
        const value: []const u8 = if (schema.dictionary) |_| blk: {
            const indices: [*]const i32 = @ptrCast(@alignCast(array.buffers.?[1].?));
            const dictionary = array.dictionary.?;
            const ends: [*]const i32 = @ptrCast(@alignCast(dictionary.buffers.?[1].?));
            const data: [*]const u8 = @ptrCast(dictionary.buffers.?[2].?);
            const index: usize = @intCast(indices[row]);
            break :blk data[@intCast(ends[index])..@intCast(ends[index + 1])];
        } else blk: {
            const ends: [*]const i32 = @ptrCast(@alignCast(array.buffers.?[1].?));
            const data: [*]const u8 = @ptrCast(array.buffers.?[2].?);
            break :blk data[@intCast(ends[row])..@intCast(ends[row + 1])];
        };
        try list.append(allocator, 1);
        try list.appendSlice(allocator, &std.mem.toBytes(@as(u32, @intCast(value.len))));
        try list.appendSlice(allocator, value);
    }
}

test "[unit] - [dictionary output]: exported dictionary arrays keep their values after the stream moves on" {
    const dictionary_fields = [_]usize{ 0, 1, 2 };
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    var plain = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &dictionary_fields, .max_rows = 500 });
    defer plain.deinit();
    var dict = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &dictionary_fields, .max_rows = 500, .dictionary_fields = &dictionary_fields });
    defer dict.deinit();
    var plain_schema = try plain.arrowSchema();
    defer plain_schema.release.?(&plain_schema);
    var dict_schema = try dict.arrowSchema();
    defer dict_schema.release.?(&dict_schema);

    var plain_values: [3]std.ArrayList(u8) = @splat(.empty);
    defer for (&plain_values) |*list| list.deinit(gpa);
    while (try plain.nextArray()) |plain_array| {
        var array = plain_array;
        defer if (array.release) |release| release(&array);
        for (&plain_values, 0..) |*list, field| try appendExported(list, gpa, plain_schema.children.?[field], array.children.?[field]);
    }

    // Hold every batch of the dictionary stream, then decode them all after the
    // stream has ended. Each array releases on its own, in reverse order.
    var held: std.ArrayList(Arrow.Array) = .empty;
    defer {
        var index = held.items.len;
        while (index > 0) {
            index -= 1;
            if (held.items[index].release) |release| release(&held.items[index]);
        }
        held.deinit(gpa);
    }
    while (try dict.nextArray()) |array| try held.append(gpa, array);
    try std.testing.expect(held.items.len > 1);

    var dict_values: [3]std.ArrayList(u8) = @splat(.empty);
    defer for (&dict_values) |*list| list.deinit(gpa);
    for (held.items) |*array| {
        for (&dict_values, 0..) |*list, field| try appendExported(list, gpa, dict_schema.children.?[field], array.children.?[field]);
    }
    for (plain_values, dict_values) |expected, actual| try std.testing.expectEqualSlices(u8, expected.items, actual.items);
}

test "[unit] - [dictionary output]: a rewound stream exports the same dictionary batches" {
    const dictionary_fields = [_]usize{ 0, 1, 2 };
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &dictionary_fields, .max_rows = 700, .dictionary_fields = &dictionary_fields });
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);

    var first: [3]std.ArrayList(u8) = @splat(.empty);
    defer for (&first) |*list| list.deinit(gpa);
    var array = (try stream.nextArray()).?;
    for (&first, 0..) |*list, field| try appendExported(list, gpa, schema.children.?[field], array.children.?[field]);
    if (array.release) |release| release(&array);

    stream.rewind();
    var again: [3]std.ArrayList(u8) = @splat(.empty);
    defer for (&again) |*list| list.deinit(gpa);
    var second = (try stream.nextArray()).?;
    defer if (second.release) |release| release(&second);
    for (&again, 0..) |*list, field| try appendExported(list, gpa, schema.children.?[field], second.children.?[field]);
    for (first, again) |expected, actual| try std.testing.expectEqualSlices(u8, expected.items, actual.items);
}

/// Streams every batch of the fallback fixture in dictionary form through `allocator`.
fn streamDictionaryFixture(allocator: std.mem.Allocator) !void {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    // One dictionary field in one batch: each allocation of the dictionary path
    // fails once.
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .fields = &.{0}, .dictionary_fields = &.{0} });
    defer stream.deinit();
    while (try stream.nextArray()) |array| {
        var owned = array;
        if (owned.release) |release| release(&owned);
    }
}

test "[failure] - [dictionary output]: the exported stream survives every allocation failure" {
    try std.testing.checkAllAllocationFailures(gpa, streamDictionaryFixture, .{});
}
