//! Tests of record assembly: flat and nested leaves assembled into Arrow
//! arrays, checked value by value against the source batches.

const std = @import("std");

const arrow = @import("arrow.zig");
const batch_mod = @import("batch.zig");
const metadata = @import("metadata.zig");
const record_mod = @import("record.zig");

const Column = record_mod.Column;
const Error = record_mod.Error;
const Plan = record_mod.Plan;
const assemble = record_mod.assemble;
const narrowInt32 = record_mod.narrowInt32;

const test_rows = 9;
const test_leaves = 14;

const test_schema = [_]metadata.SchemaNode{
    .{ .name = "schema", .num_children = 13 },
    .{ .name = "i32", .physical_type = .int32, .repetition = .required },
    .{ .name = "i16", .physical_type = .int32, .repetition = .optional, .logical_type = .{ .integer = .{ .bit_width = 16, .signed = true } } },
    .{ .name = "u8", .physical_type = .int32, .repetition = .optional, .logical_type = .{ .integer = .{ .bit_width = 8, .signed = false } } },
    .{ .name = "i64", .physical_type = .int64, .repetition = .optional },
    .{ .name = "f64", .physical_type = .double, .repetition = .optional },
    .{ .name = "flag", .physical_type = .boolean, .repetition = .optional },
    .{ .name = "text", .physical_type = .byte_array, .repetition = .optional, .logical_type = .string },
    .{ .name = "blob", .physical_type = .byte_array, .repetition = .optional },
    .{ .name = "fixed4", .physical_type = .fixed_len_byte_array, .type_length = 4, .repetition = .optional },
    .{ .name = "dec", .physical_type = .int32, .repetition = .optional, .logical_type = .{ .decimal = .{ .precision = 5, .scale = 2 } } },
    .{ .name = "ts96", .physical_type = .int96, .repetition = .optional },
    .{ .name = "group", .repetition = .optional, .num_children = 2 },
    .{ .name = "i32", .physical_type = .int32, .repetition = .optional },
    .{ .name = "text", .physical_type = .byte_array, .repetition = .optional, .logical_type = .string },
    .{ .name = "record", .repetition = .required, .num_children = 1 },
    .{ .name = "i64", .physical_type = .int64, .repetition = .required },
};

/// Sets bit `i` of `bitmap`. Arrow stores validity and booleans as bit `i % 8`
/// of byte `i / 8`, least significant first. The checks read bits with the same
/// rule, written out here rather than shared with the production bit helpers.
fn setBit(bitmap: []u8, i: usize, value: bool) void {
    const mask = @as(u8, 1) << @intCast(i % 8);
    if (value) bitmap[i / 8] |= mask else bitmap[i / 8] &= ~mask;
}

/// A spaced leaf whose rows are valid where `valid` says, or where `levels`
/// reaches `max_def` when `max_def` is above 1, as the decoder builds it.
fn testLeaf(allocator: std.mem.Allocator, physical: metadata.PhysicalType, type_length: u32, max_def: u16, valid: []const bool, levels: []const u16) !batch_mod.ColumnChunk {
    const rows = if (max_def > 1) levels.len else valid.len;
    var batch: batch_mod.ColumnChunk = .{ .physical_type = physical, .type_length = type_length, .max_definition_level = max_def, .len = rows, .value_count = rows, .row_count = rows };
    if (max_def > 1) try batch.def_levels.appendSlice(allocator, levels);
    if (max_def > 0) {
        try batch.validity_bits.resize(allocator, (rows + 7) / 8);
        @memset(batch.validity_bits.items, 0);
        for (0..rows) |i| {
            const present = if (max_def > 1) levels[i] == max_def else valid[i];
            setBit(batch.validity_bits.items, i, present);
            batch.null_slots += @intFromBool(!present);
        }
        batch.null_entries = batch.null_slots;
    }
    return batch;
}

fn appendTestValues(comptime T: type, allocator: std.mem.Allocator, batch: *batch_mod.ColumnChunk, values: []const T) !void {
    try batch.value_bytes.appendSlice(allocator, std.mem.sliceAsBytes(values));
}

fn appendTestBools(allocator: std.mem.Allocator, batch: *batch_mod.ColumnChunk, values: []const bool) !void {
    try batch.value_bytes.resize(allocator, (values.len + 7) / 8);
    @memset(batch.value_bytes.items, 0);
    for (values, 0..) |value, i| setBit(batch.value_bytes.items, i, value);
}

fn appendTestStrings(allocator: std.mem.Allocator, batch: *batch_mod.ColumnChunk, values: []const []const u8) !void {
    try batch.offsets.append(allocator, 0);
    for (values) |value| {
        try batch.bytes.appendSlice(allocator, value);
        try batch.offsets.append(allocator, @intCast(batch.bytes.items.len));
    }
}

/// Builds the leaves of `test_schema` in leaf order. Null slots hold zero, an
/// empty byte array, or zero bytes, as the decoder leaves them. The struct's
/// children have definition levels, and the struct is null where its level is 0.
fn buildTestLeaves(allocator: std.mem.Allocator, batches: *[test_leaves]batch_mod.ColumnChunk) !void {
    const all: [test_rows]bool = @splat(true);
    const nothing = [_]u16{};
    const i16_valid = [_]bool{ true, false, true, true, false, true, true, true, true };
    const u8_valid = [_]bool{ true, true, true, false, true, true, false, true, true };
    const i64_valid = [_]bool{ false, true, true, true, false, true, true, true, false };
    const f64_valid = [_]bool{ true, true, false, true, true, true, true, false, true };
    const flag_valid = [_]bool{ true, true, true, true, false, true, true, true, true };
    const text_valid = [_]bool{ true, true, false, true, true, true, true, true, false };
    const blob_valid = [_]bool{ true, false, true, true, true, true, true, true, true };
    const fixed_valid = [_]bool{ true, true, true, false, true, true, true, true, true };
    const dec_valid = [_]bool{ true, true, false, true, true, true, true, true, true };
    const ts_valid = [_]bool{ true, false, true, true, true, true, true, true, true };

    const group = [_]bool{ true, true, false, true, true, true, false, true, true };
    const group_i32 = [_]bool{ true, false, true, true, false, true, true, true, true };
    const group_text = [_]bool{ true, true, false, true, true, false, true, true, true };
    var group_i32_levels: [test_rows]u16 = undefined;
    var group_text_levels: [test_rows]u16 = undefined;
    for (0..test_rows) |i| {
        group_i32_levels[i] = if (!group[i]) 0 else if (group_i32[i]) 2 else 1;
        group_text_levels[i] = if (!group[i]) 0 else if (group_text[i]) 2 else 1;
    }

    batches[0] = try testLeaf(allocator, .int32, 0, 0, &all, &nothing);
    try appendTestValues(i32, allocator, &batches[0], &.{ 1, -2, 3, -4, 5, -6, 7, -8, 9 });
    batches[1] = try testLeaf(allocator, .int32, 0, 1, &i16_valid, &nothing);
    try appendTestValues(i32, allocator, &batches[1], &.{ 300, 0, -5, 7, 0, -2000, 100, 9, -9 });
    batches[2] = try testLeaf(allocator, .int32, 0, 1, &u8_valid, &nothing);
    try appendTestValues(i32, allocator, &batches[2], &.{ 0, 255, 1, 0, 7, 200, 0, 3, 4 });
    batches[3] = try testLeaf(allocator, .int64, 0, 1, &i64_valid, &nothing);
    try appendTestValues(i64, allocator, &batches[3], &.{ 0, 1 << 40, -7, 8, 0, 9, 10, 11, 0 });
    batches[4] = try testLeaf(allocator, .double, 0, 1, &f64_valid, &nothing);
    try appendTestValues(f64, allocator, &batches[4], &.{ 1.5, -2.25, 0, 3.0, 4.5, 5.5, 6.25, 0, 8.0 });
    batches[5] = try testLeaf(allocator, .boolean, 0, 1, &flag_valid, &nothing);
    try appendTestBools(allocator, &batches[5], &.{ true, false, true, true, false, true, false, true, true });
    batches[6] = try testLeaf(allocator, .byte_array, 0, 1, &text_valid, &nothing);
    try appendTestStrings(allocator, &batches[6], &.{ "abc", "", "", "\xc3\xa9", "xyz", "w\xc3\xb6rd", "n", "\xc3\x9f", "" });
    batches[7] = try testLeaf(allocator, .byte_array, 0, 1, &blob_valid, &nothing);
    try appendTestStrings(allocator, &batches[7], &.{ "\xff\x00", "", "\x80", "a", "bc", "", "\xc3", "xy", "z" });
    batches[8] = try testLeaf(allocator, .fixed_len_byte_array, 4, 1, &fixed_valid, &nothing);
    try appendTestValues(u8, allocator, &batches[8], &[_]u8{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 9, 9, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5 });
    batches[9] = try testLeaf(allocator, .int32, 0, 1, &dec_valid, &nothing);
    try appendTestValues(i32, allocator, &batches[9], &.{ 12345, -1, 0, 99999, 7, -99999, 1, 2, 3 });
    batches[10] = try testLeaf(allocator, .int96, 0, 1, &ts_valid, &nothing);
    var timestamps: [test_rows][12]u8 = @splat(@as([12]u8, @splat(0)));
    for (0..test_rows) |i| {
        if (!ts_valid[i]) continue;
        std.mem.writeInt(i64, timestamps[i][0..8], @as(i64, @intCast(i + 1)) * 1000, .little);
        std.mem.writeInt(i32, timestamps[i][8..12], 2440588, .little);
    }
    try appendTestValues([12]u8, allocator, &batches[10], &timestamps);
    batches[11] = try testLeaf(allocator, .int32, 0, 2, &.{}, &group_i32_levels);
    try appendTestValues(i32, allocator, &batches[11], &.{ 10, 0, 0, 40, 0, 60, 0, 80, 90 });
    batches[12] = try testLeaf(allocator, .byte_array, 0, 2, &.{}, &group_text_levels);
    try appendTestStrings(allocator, &batches[12], &.{ "a", "bb", "", "ddd", "e", "", "", "h", "i" });
    batches[13] = try testLeaf(allocator, .int64, 0, 0, &all, &nothing);
    try appendTestValues(i64, allocator, &batches[13], &.{ 0, 100, 200, 300, 400, 500, 600, 700, 800 });
}

fn deinitTestLeaves(allocator: std.mem.Allocator, batches: *[test_leaves]batch_mod.ColumnChunk) void {
    for (batches) |*batch| batch.deinit(allocator);
}

/// Assembles rows `[start, start + rows)` of `batches`, one batch per leaf.
fn assembleRange(allocator: std.mem.Allocator, plan: *Plan, batches: *[test_leaves]batch_mod.ColumnChunk, start: usize, rows: usize) Error!arrow.Array {
    for (plan.columns, 0..) |*column, i| column.* = .{ .batch = &batches[i], .entry = start, .entry_end = start + rows, .slot = start, .slot_end = start + rows };
    return assemble(allocator, plan, rows, null, &.{});
}

fn validAt(array: *const arrow.Array, i: usize) bool {
    const bitmap: [*]const u8 = @ptrCast(array.buffers.?[0] orelse return true);
    return (bitmap[i / 8] >> @intCast(i % 8)) & 1 == 1;
}

fn bytesOf(pointer: ?*const anyopaque, len: usize) []const u8 {
    const bytes: [*]const u8 = @ptrCast(pointer.?);
    return bytes[0..len];
}

/// Width in bytes of one value of an Arrow fixed-width format string.
fn formatWidth(format: []const u8) usize {
    if (std.mem.startsWith(u8, format, "w:")) return std.fmt.parseInt(usize, format[2..], 10) catch unreachable;
    if (std.mem.startsWith(u8, format, "d:")) return 16;
    if (std.mem.startsWith(u8, format, "ts")) return 8;
    if (std.mem.startsWith(u8, format, "tt")) return if (format[2] == 'm') 4 else 8;
    if (std.mem.startsWith(u8, format, "td")) return 4;
    return switch (format[0]) {
        'c', 'C' => 1,
        's', 'S', 'e' => 2,
        'i', 'I', 'f' => 4,
        'l', 'L', 'g' => 8,
        else => unreachable,
    };
}

/// Checks that `actual` equals `expected` in length, nulls, validity, and the
/// bytes each format defines, recursively.
fn expectSameArray(schema: *const arrow.Schema, expected: *const arrow.Array, actual: *const arrow.Array) !void {
    const format = std.mem.span(schema.format.?);
    const len: usize = @intCast(expected.length);
    try std.testing.expectEqual(expected.length, actual.length);
    try std.testing.expectEqual(expected.null_count, actual.null_count);
    try std.testing.expectEqual(expected.buffers.?[0] == null, actual.buffers.?[0] == null);
    for (0..len) |i| try std.testing.expectEqual(validAt(expected, i), validAt(actual, i));
    if (std.mem.eql(u8, format, "+s")) {
        try std.testing.expectEqual(expected.n_children, actual.n_children);
        for (0..@intCast(actual.n_children)) |i| try expectSameArray(schema.children.?[i], expected.children.?[i], actual.children.?[i]);
        return;
    }
    if (std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+m")) {
        try std.testing.expectEqual(expected.n_children, actual.n_children);
        const want_offsets: [*]align(1) const i32 = @ptrCast(expected.buffers.?[1].?);
        const got_offsets: [*]align(1) const i32 = @ptrCast(actual.buffers.?[1].?);
        for (0..len + 1) |i| try std.testing.expectEqual(want_offsets[i], got_offsets[i]);
        try expectSameArray(schema.children.?[0], expected.children.?[0], actual.children.?[0]);
        return;
    }
    const want = expected.buffers.?;
    const got = actual.buffers.?;
    if (std.mem.eql(u8, format, "b")) {
        try std.testing.expectEqualSlices(u8, bytesOf(want[1], (len + 7) / 8), bytesOf(got[1], (len + 7) / 8));
    } else if (std.mem.eql(u8, format, "z") or std.mem.eql(u8, format, "u")) {
        const want_offsets: [*]align(1) const i32 = @ptrCast(want[1].?);
        const got_offsets: [*]align(1) const i32 = @ptrCast(got[1].?);
        for (0..len + 1) |i| try std.testing.expectEqual(want_offsets[i], got_offsets[i]);
        const total: usize = @intCast(want_offsets[len]);
        try std.testing.expectEqualSlices(u8, bytesOf(want[2], total), bytesOf(got[2], total));
    } else {
        const width = formatWidth(format);
        try std.testing.expectEqualSlices(u8, bytesOf(want[1], len * width), bytesOf(got[1], len * width));
    }
}

test "[unit] - [record]: column copies match the per-record path on every flat leaf kind" {
    const allocator = std.testing.allocator;
    var batches: [test_leaves]batch_mod.ColumnChunk = @splat(.{});
    defer deinitTestLeaves(allocator, &batches);
    try buildTestLeaves(allocator, &batches);
    var plan = try Plan.init(allocator, &test_schema, test_leaves, null, null, &.{}, &.{});
    defer plan.deinit();
    var exported = try plan.exportSchema(allocator);
    defer exported.release.?(&exported);

    // The full range, and a slice that starts inside the struct's null run.
    for ([_][2]usize{ .{ 0, test_rows }, .{ 2, 6 } }) |range| {
        plan.by_column = true;
        var copied = try assembleRange(allocator, &plan, &batches, range[0], range[1]);
        defer if (copied.release) |release| release(&copied);
        plan.by_column = false;
        var reference = try assembleRange(allocator, &plan, &batches, range[0], range[1]);
        defer if (reference.release) |release| release(&reference);
        try expectSameArray(&exported, &reference, &copied);
    }
}

test "[failure] - [record]: the array comparison refuses a changed value" {
    const allocator = std.testing.allocator;
    var batches: [test_leaves]batch_mod.ColumnChunk = @splat(.{});
    defer deinitTestLeaves(allocator, &batches);
    try buildTestLeaves(allocator, &batches);
    var plan = try Plan.init(allocator, &test_schema, test_leaves, null, null, &.{}, &.{});
    defer plan.deinit();
    var exported = try plan.exportSchema(allocator);
    defer exported.release.?(&exported);
    var reference = try assembleRange(allocator, &plan, &batches, 0, test_rows);
    defer if (reference.release) |release| release(&reference);
    var changed = try assembleRange(allocator, &plan, &batches, 0, test_rows);
    defer if (changed.release) |release| release(&changed);
    // The first leaf is the required int32 column; this flips the low bit of its first value.
    const values: [*]u8 = @ptrCast(@constCast(changed.children.?[0].buffers.?[1].?));
    values[0] ^= 1;
    try std.testing.expectError(error.TestExpectedEqual, expectSameArray(&exported, &reference, &changed));
}

test "[edge] - [record]: narrowInt32 accepts the bounds of each narrow type and refuses one past them" {
    inline for (.{ i8, u8, i16, u16 }) |T| {
        const low: i32 = if (@typeInfo(T).int.signedness == .signed) std.math.minInt(T) else 0;
        const high: i32 = std.math.maxInt(T);
        // Eleven values: one vector of eight, then a three-value tail, with the bounds in both.
        const values = [_]i32{ low, high, 0, low, high, high, low, 1, low, high, 0 };
        var source: [values.len * 4]u8 = undefined;
        var out: [values.len]T = undefined;
        for (values, 0..) |value, i| std.mem.writeInt(i32, source[i * 4 ..][0..4], value, .little);
        try std.testing.expect(narrowInt32(T, &out, &source));
        for (values, out) |value, item| try std.testing.expectEqual(value, @as(i32, item));
        // One value past either bound, in a vector lane and in the tail.
        for ([_]usize{ 5, 9 }) |at| {
            for ([_]i32{ high + 1, low - 1 }) |past| {
                var changed = values;
                changed[at] = past;
                for (changed, 0..) |value, i| std.mem.writeInt(i32, source[i * 4 ..][0..4], value, .little);
                try std.testing.expect(!narrowInt32(T, &out, &source));
            }
        }
    }
}

test "[unit] - [record]: a flat struct's children are null where the struct is" {
    const allocator = std.testing.allocator;
    var batches: [test_leaves]batch_mod.ColumnChunk = @splat(.{});
    defer deinitTestLeaves(allocator, &batches);
    try buildTestLeaves(allocator, &batches);
    var plan = try Plan.init(allocator, &test_schema, test_leaves, null, null, &.{}, &.{});
    defer plan.deinit();
    var array = try assembleRange(allocator, &plan, &batches, 0, test_rows);
    defer if (array.release) |release| release(&array);
    // Group rows 2 and 6 are null, and so are their children there. Each child
    // also has its own nulls: rows 1 and 4 for the INT32, row 5 for the text.
    const group = array.children.?[11];
    try std.testing.expectEqual(@as(i64, 2), group.null_count);
    const inner = group.children.?[0];
    const text = group.children.?[1];
    try std.testing.expectEqual(@as(i64, 4), inner.null_count);
    try std.testing.expectEqual(@as(i64, 3), text.null_count);
    try std.testing.expect(!validAt(inner, 2) and !validAt(inner, 6) and !validAt(text, 2) and !validAt(text, 6));
    try std.testing.expect(validAt(inner, 0) and validAt(text, 0));
    // The INT16 column keeps its two-byte values.
    const i16_values: [*]align(1) const i16 = @ptrCast(array.children.?[1].buffers.?[1].?);
    try std.testing.expectEqual(@as(i16, -2000), i16_values[5]);
}

test "[failure] - [record]: refuses invalid UTF-8 values on both paths" {
    const allocator = std.testing.allocator;
    const text_schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "text", .physical_type = .byte_array, .repetition = .optional, .logical_type = .string },
    };
    for ([_][2][]const u8{ .{ "\xc3", "\xa9" }, .{ "ok", "\xff" } }) |values| {
        var batch = try testLeaf(allocator, .byte_array, 0, 1, &.{ true, true }, &.{});
        defer batch.deinit(allocator);
        try appendTestStrings(allocator, &batch, &values);
        var batches = [_]batch_mod.ColumnChunk{batch};
        var plan = try Plan.init(allocator, &text_schema, 1, null, null, &.{}, &.{});
        defer plan.deinit();
        for ([_]bool{ true, false }) |by_column| {
            plan.by_column = by_column;
            for (plan.columns, 0..) |*column, i| column.* = .{ .batch = &batches[i], .entry = 0, .entry_end = 2, .slot = 0, .slot_end = 2 };
            try std.testing.expectError(error.InvalidArray, assemble(allocator, &plan, 2, null, &.{}));
        }
    }
}

test "[failure] - [record]: refuses a null struct whose child holds a value on both paths" {
    const allocator = std.testing.allocator;
    const group_schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "group", .repetition = .optional, .num_children = 2 },
        .{ .name = "a", .physical_type = .int32, .repetition = .optional },
        .{ .name = "b", .physical_type = .int32, .repetition = .optional },
    };
    // Row 0 has the struct null (its first child's level is 0), but the second child holds a value.
    var a = try testLeaf(allocator, .int32, 0, 2, &.{}, &.{ 0, 2, 1 });
    defer a.deinit(allocator);
    try appendTestValues(i32, allocator, &a, &.{ 0, 2, 0 });
    var b = try testLeaf(allocator, .int32, 0, 2, &.{}, &.{ 2, 2, 1 });
    defer b.deinit(allocator);
    try appendTestValues(i32, allocator, &b, &.{ 5, 6, 0 });
    var batches = [_]batch_mod.ColumnChunk{ a, b };
    var plan = try Plan.init(allocator, &group_schema, 2, null, null, &.{}, &.{});
    defer plan.deinit();
    for ([_]bool{ true, false }) |by_column| {
        plan.by_column = by_column;
        for (plan.columns, 0..) |*column, i| column.* = .{ .batch = &batches[i], .entry = 0, .entry_end = 3, .slot = 0, .slot_end = 3 };
        try std.testing.expectError(error.InvalidMetadata, assemble(allocator, &plan, 3, null, &.{}));
    }
}

fn assembleFixture(allocator: std.mem.Allocator, batches: *[test_leaves]batch_mod.ColumnChunk) !void {
    var plan = try Plan.init(allocator, &test_schema, test_leaves, null, null, &.{}, &.{});
    defer plan.deinit();
    var array = try assembleRange(allocator, &plan, batches, 2, 6);
    if (array.release) |release| release(&array);
}

test "[failure] - [record]: flat assembly survives every allocation failure" {
    const allocator = std.testing.allocator;
    var batches: [test_leaves]batch_mod.ColumnChunk = @splat(.{});
    defer deinitTestLeaves(allocator, &batches);
    try buildTestLeaves(allocator, &batches);
    try std.testing.checkAllAllocationFailures(allocator, assembleFixture, .{&batches});
}

/// A repeated int32 leaf from its level entries. `values` holds one value per
/// slot, which is one per entry at or above `element_def`; a slot is valid where
/// its definition level is `max_def`.
fn repeatedLeaf(allocator: std.mem.Allocator, max_def: u16, max_rep: u16, element_def: u16, defs: []const u16, reps: []const u16, values: []const i32) !batch_mod.ColumnChunk {
    var batch: batch_mod.ColumnChunk = .{ .physical_type = .int32, .max_definition_level = max_def, .max_repetition_level = max_rep, .element_definition_level = element_def, .len = defs.len };
    try batch.def_levels.appendSlice(allocator, defs);
    try batch.rep_levels.appendSlice(allocator, reps);
    var slots: usize = 0;
    var records: usize = 0;
    for (defs, reps) |d, r| {
        slots += @intFromBool(d >= element_def);
        records += @intFromBool(r == 0);
    }
    if (slots != values.len) return error.InvalidTestData;
    batch.value_count = slots;
    batch.row_count = records;
    try batch.validity_bits.resize(allocator, (slots + 7) / 8);
    @memset(batch.validity_bits.items, 0);
    var slot: usize = 0;
    for (defs) |d| {
        if (d < element_def) continue;
        const valid = d == max_def;
        setBit(batch.validity_bits.items, slot, valid);
        batch.null_slots += @intFromBool(!valid);
        slot += 1;
    }
    batch.null_entries = batch.null_slots;
    try batch.value_bytes.appendSlice(allocator, std.mem.sliceAsBytes(values));
    return batch;
}

/// The leaf range of records `[from, to)` of a repeated batch: its entries and
/// slots, counted from the record starts. Records start at repetition level 0.
fn recordColumn(batch: *const batch_mod.ColumnChunk, from: usize, to: usize) Column {
    var column: Column = .{ .batch = batch, .entry = batch.len, .entry_end = batch.len, .slot = batch.value_count, .slot_end = batch.value_count };
    var record: usize = 0;
    var slot: usize = 0;
    for (0..batch.len) |entry| {
        if (batch.rep_levels.items[entry] == 0) {
            if (record == from) {
                column.entry = entry;
                column.slot = slot;
            }
            if (record == to) {
                column.entry_end = entry;
                column.slot_end = slot;
                break;
            }
            record += 1;
        }
        slot += @intFromBool(batch.def_levels.items[entry] >= batch.element_definition_level);
    }
    return column;
}

/// Assembles the record ranges of `batches` with the bulk path and with the
/// per-record reference, and checks that both give the same arrays.
fn expectBulkMatchesReference(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, batches: []batch_mod.ColumnChunk, records: usize) !void {
    var plan = try Plan.init(allocator, schema, batches.len, null, null, &.{}, &.{});
    defer plan.deinit();
    var exported = try plan.exportSchema(allocator);
    defer exported.release.?(&exported);
    for ([_][2]usize{ .{ 0, records }, .{ 0, 2 }, .{ 2, records }, .{ 1, 3 } }) |range| {
        var copied: arrow.Array = undefined;
        var reference: arrow.Array = undefined;
        for ([_]bool{ true, false }) |by_column| {
            plan.by_column = by_column;
            for (plan.columns, batches) |*column, *batch| column.* = recordColumn(batch, range[0], range[1]);
            const array = try assemble(allocator, &plan, range[1] - range[0], null, &.{});
            if (by_column) copied = array else reference = array;
        }
        defer if (copied.release) |release| release(&copied);
        defer if (reference.release) |release| release(&reference);
        try expectSameArray(&exported, &reference, &copied);
    }
}

/// The offsets of a list or map array, as `count + 1` values.
fn offsetsOf(array: *const arrow.Array, count: usize) []const i32 {
    const offsets: [*]const i32 = @ptrCast(@alignCast(array.buffers.?[1].?));
    return offsets[0 .. count + 1];
}

test "[unit] - [record]: a list's offsets and elements match the per-record path" {
    const allocator = std.testing.allocator;
    // Rows: null, empty, [1, null, 3], empty, [null], [7].
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "xs", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .physical_type = .int32, .repetition = .optional },
    };
    var batches = [_]batch_mod.ColumnChunk{try repeatedLeaf(allocator, 3, 1, 2, &.{ 0, 1, 3, 2, 3, 1, 2, 3 }, &.{ 0, 0, 0, 1, 1, 0, 0, 0 }, &.{ 1, 0, 3, 0, 7 })};
    defer batches[0].deinit(allocator);
    try expectBulkMatchesReference(allocator, &schema, &batches, 6);

    var plan = try Plan.init(allocator, &schema, 1, null, null, &.{}, &.{});
    defer plan.deinit();
    plan.columns[0] = recordColumn(&batches[0], 0, 6);
    var array = try assemble(allocator, &plan, 6, null, &.{});
    defer if (array.release) |release| release(&array);
    const list = array.children.?[0];
    try std.testing.expectEqualSlices(i32, &.{ 0, 0, 0, 3, 3, 4, 5 }, offsetsOf(list, 6));
    try std.testing.expectEqual(@as(i64, 1), list.null_count);
    try std.testing.expectEqual(@as(i64, 2), list.children.?[0].null_count);
}

test "[unit] - [record]: a list of nullable structs matches the per-record path" {
    const allocator = std.testing.allocator;
    // Rows: null list, [{a: 1, b: 2}, null], empty, [{a: null, b: 5}].
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "xs", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .repetition = .optional, .num_children = 2 },
        .{ .name = "a", .physical_type = .int32, .repetition = .optional },
        .{ .name = "b", .physical_type = .int32, .repetition = .optional },
    };
    var batches = [_]batch_mod.ColumnChunk{
        try repeatedLeaf(allocator, 4, 1, 2, &.{ 0, 4, 2, 1, 3 }, &.{ 0, 0, 1, 0, 0 }, &.{ 1, 0, 0 }),
        try repeatedLeaf(allocator, 4, 1, 2, &.{ 0, 4, 2, 1, 4 }, &.{ 0, 0, 1, 0, 0 }, &.{ 2, 0, 5 }),
    };
    defer for (&batches) |*batch| batch.deinit(allocator);
    try expectBulkMatchesReference(allocator, &schema, &batches, 4);

    var plan = try Plan.init(allocator, &schema, 2, null, null, &.{}, &.{});
    defer plan.deinit();
    for (plan.columns, &batches) |*column, *batch| column.* = recordColumn(batch, 0, 4);
    var array = try assemble(allocator, &plan, 4, null, &.{});
    defer if (array.release) |release| release(&array);
    const list = array.children.?[0];
    try std.testing.expectEqualSlices(i32, &.{ 0, 0, 2, 2, 3 }, offsetsOf(list, 4));
    try std.testing.expectEqual(@as(i64, 1), list.null_count);
    const element = list.children.?[0];
    try std.testing.expectEqual(@as(i64, 1), element.null_count);
    try std.testing.expectEqual(@as(i64, 2), element.children.?[0].null_count);
    try std.testing.expectEqual(@as(i64, 1), element.children.?[1].null_count);
}

test "[failure] - [record]: a list of nullable structs refuses a null struct whose child holds a value" {
    const allocator = std.testing.allocator;
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "xs", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .repetition = .optional, .num_children = 2 },
        .{ .name = "a", .physical_type = .int32, .repetition = .optional },
        .{ .name = "b", .physical_type = .int32, .repetition = .optional },
    };
    // The null struct of row 1 has its second child at definition 3, above the struct's 2.
    var batches = [_]batch_mod.ColumnChunk{
        try repeatedLeaf(allocator, 4, 1, 2, &.{ 0, 4, 2, 1, 3 }, &.{ 0, 0, 1, 0, 0 }, &.{ 1, 0, 0 }),
        try repeatedLeaf(allocator, 4, 1, 2, &.{ 0, 4, 3, 1, 4 }, &.{ 0, 0, 1, 0, 0 }, &.{ 2, 0, 5 }),
    };
    defer for (&batches) |*batch| batch.deinit(allocator);
    var plan = try Plan.init(allocator, &schema, 2, null, null, &.{}, &.{});
    defer plan.deinit();
    for ([_]bool{ true, false }) |by_column| {
        plan.by_column = by_column;
        for (plan.columns, &batches) |*column, *batch| column.* = recordColumn(batch, 0, 4);
        try std.testing.expectError(error.InvalidMetadata, assemble(allocator, &plan, 4, null, &.{}));
    }
}

test "[unit] - [record]: a list of lists matches the per-record path" {
    const allocator = std.testing.allocator;
    // Rows: null, empty, [[1, 2], null, []], [[5]], [[null]].
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "xss", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "inner", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .physical_type = .int32, .repetition = .optional },
    };
    var batches = [_]batch_mod.ColumnChunk{try repeatedLeaf(allocator, 5, 2, 4, &.{ 0, 1, 5, 5, 2, 3, 5, 4 }, &.{ 0, 0, 0, 2, 1, 1, 0, 0 }, &.{ 1, 2, 5, 0 })};
    defer batches[0].deinit(allocator);
    try expectBulkMatchesReference(allocator, &schema, &batches, 5);

    var plan = try Plan.init(allocator, &schema, 1, null, null, &.{}, &.{});
    defer plan.deinit();
    plan.columns[0] = recordColumn(&batches[0], 0, 5);
    var array = try assemble(allocator, &plan, 5, null, &.{});
    defer if (array.release) |release| release(&array);
    const outer = array.children.?[0];
    try std.testing.expectEqualSlices(i32, &.{ 0, 0, 0, 3, 4, 5 }, offsetsOf(outer, 5));
    const inner = outer.children.?[0];
    try std.testing.expectEqualSlices(i32, &.{ 0, 2, 2, 2, 3, 4 }, offsetsOf(inner, 5));
    try std.testing.expectEqual(@as(i64, 1), inner.null_count);
}
