//! Single leaf columns read in place of whole fields: structs and lists keep the listed columns
//! and nothing else, with the same rows, nulls, and values as a read of every column.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

const Array = zparq.arrow.Array;
const Schema = zparq.arrow.Schema;

/// Structs, lists, and a map, some inside each other, in one row group each.
const files = [_][]const u8{ support.fixtures.nested, support.fixtures.struct_list, support.fixtures.case_types };

fn nameOf(schema: *const Schema) []const u8 {
    return std.mem.span(schema.name.?);
}

fn formatOf(schema: *const Schema) []const u8 {
    return std.mem.span(schema.format.?);
}

/// Checks that `part` is `whole` without some of its descendants.
fn expectPart(part_schema: *const Schema, part: *const Array, whole_schema: *const Schema, whole: *const Array) !void {
    try std.testing.expectEqualStrings(formatOf(whole_schema), formatOf(part_schema));
    try std.testing.expectEqualStrings(nameOf(whole_schema), nameOf(part_schema));
    try std.testing.expectEqual(whole_schema.flags, part_schema.flags);
    try std.testing.expectEqual(whole.length, part.length);
    try std.testing.expectEqual(whole.null_count, part.null_count);
    const format = formatOf(whole_schema);
    const rows: usize = @intCast(whole.length);
    const from: usize = @intCast(part.offset);
    const whole_from: usize = @intCast(whole.offset);
    const variable = format[0] == 'u' or format[0] == 'z';
    const lists = std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+m");
    for (0..rows) |i| {
        const valid = support.validAt(whole, whole_from + i);
        try std.testing.expectEqual(valid, support.validAt(part, from + i));
        if (lists or variable) {
            const ends: [*]const u8 = @ptrCast(part.buffers.?[1].?);
            const whole_ends: [*]const u8 = @ptrCast(whole.buffers.?[1].?);
            const start = support.offsetAt(ends, from + i, false);
            const end = support.offsetAt(ends, from + i + 1, false);
            try std.testing.expectEqual(support.offsetAt(whole_ends, whole_from + i, false), start);
            try std.testing.expectEqual(support.offsetAt(whole_ends, whole_from + i + 1, false), end);
            if (!variable or start == end) continue;
            const bytes: [*]const u8 = @ptrCast(part.buffers.?[2].?);
            const whole_bytes: [*]const u8 = @ptrCast(whole.buffers.?[2].?);
            try std.testing.expectEqualSlices(u8, whole_bytes[start..end], bytes[start..end]);
        } else if (format[0] != '+' and valid) {
            const values: [*]const u8 = @ptrCast(part.buffers.?[1].?);
            const whole_values: [*]const u8 = @ptrCast(whole.buffers.?[1].?);
            if (format[0] == 'b') {
                const at = from + i;
                const whole_at = whole_from + i;
                try std.testing.expectEqual(whole_values[whole_at / 8] >> @intCast(whole_at % 8) & 1, values[at / 8] >> @intCast(at % 8) & 1);
                continue;
            }
            const width = support.fixedWidth(format);
            try std.testing.expectEqualSlices(u8, whole_values[(whole_from + i) * width ..][0..width], values[(from + i) * width ..][0..width]);
        }
    }
    // The children that are left keep their order.
    var next: usize = 0;
    for (0..@intCast(part_schema.n_children)) |i| {
        const child = part_schema.children.?[i];
        while (!std.mem.eql(u8, nameOf(whole_schema.children.?[next]), nameOf(child))) next += 1;
        try expectPart(child, part.children.?[i], whole_schema.children.?[next], whole.children.?[next]);
        next += 1;
    }
}

/// Number of leaf columns below `schema`.
fn leavesOf(schema: *const Schema) usize {
    if (schema.n_children == 0) return 1;
    var count: usize = 0;
    for (schema.children.?[0..@intCast(schema.n_children)]) |child| count += leavesOf(child);
    return count;
}

/// Whether `columns` holds one part of a map without the other, which Arrow has no type for.
fn halvesMap(reader: *const zparq.Reader, columns: []const usize) bool {
    var keys = false;
    var values = false;
    for (columns) |column| {
        const path = reader.metadata.columns[column].path;
        if (path.len < 3 or !std.mem.eql(u8, path[1], "key_value")) continue;
        if (std.mem.eql(u8, path[2], "key")) keys = true else values = true;
    }
    return keys != values;
}

test "[property] - [columns]: any columns of nested files hold what a read of all columns holds" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for (files) |bytes| {
        var reader = try zparq.openBuffer(gpa, bytes, .{});
        defer reader.deinit();
        var all = try zparq.RecordBatchReader.init(gpa, &reader, .{});
        defer all.deinit();
        var whole = (try all.nextArrow()).?;
        defer whole.array.release.?(&whole.array);
        defer whole.schema.release.?(&whole.schema);
        const count = reader.metadata.columns.len;
        const subsets = @as(usize, 1) << @intCast(count);
        // Every subset of a few columns, and of more columns each one alone and some at random.
        for (1..@min(subsets, 64)) |k| {
            const chosen = if (subsets <= 64) k else if (k <= count) @as(usize, 1) << @intCast(k - 1) else random.intRangeLessThan(usize, 1, subsets);
            var buffer: [16]usize = undefined;
            var columns: std.ArrayList(usize) = .initBuffer(&buffer);
            for (0..count) |column| if (chosen >> @intCast(column) & 1 == 1) columns.appendAssumeCapacity(column);
            var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .columns = columns.items });
            defer stream.deinit();
            // The views are the listed leaves, with the levels and slots of a read of their own.
            const batch = (try stream.next()).?;
            try std.testing.expectEqual(columns.items.len, batch.columns.len);
            for (batch.columns, columns.items) |view, column| {
                var leaf = try reader.readColumn(gpa, 0, column, .{});
                defer leaf.deinit(gpa);
                try std.testing.expectEqual(leaf.len, if (view.batch.max_repetition_level == 0) view.len else view.batch.len);
                if (leaf.repetitionLevels()) |levels| try std.testing.expectEqualSlices(u16, levels, view.batch.repetitionLevels().?);
            }
            stream.rewind();
            if (halvesMap(&reader, columns.items)) {
                try std.testing.expectError(error.UnsupportedNesting, stream.nextArrow());
                continue;
            }
            var part = (try stream.nextArrow()).?;
            defer part.array.release.?(&part.array);
            defer part.schema.release.?(&part.schema);
            try std.testing.expectEqual(columns.items.len, leavesOf(&part.schema));
            try expectPart(&part.schema, &part.array, &whole.schema, &whole.array);
        }
    }
}

test "[unit] - [columns]: fields come in the order their columns are listed" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    const columns = [_]usize{ reader.findColumn("point.y").?, reader.findColumn("list_i32.list.element").? };
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .columns = &columns });
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    try std.testing.expectEqual(@as(i64, 2), schema.n_children);
    try std.testing.expectEqualStrings("point", nameOf(schema.children.?[0]));
    try std.testing.expectEqual(@as(i64, 1), schema.children.?[0].n_children);
    try std.testing.expectEqualStrings("y", nameOf(schema.children.?[0].children.?[0]));
    try std.testing.expectEqualStrings("list_i32", nameOf(schema.children.?[1]));
}

test "[failure] - [columns]: columns that cannot be read are refused" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    try std.testing.expectError(error.ColumnOutOfRange, zparq.RecordBatchReader.init(gpa, &reader, .{ .columns = &.{3} }));
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .columns = &.{ 1, 1 } }));
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .columns = &.{1}, .fields = &.{0} }));
}

fn columnsOnce(allocator: std.mem.Allocator, reader: *zparq.Reader) !void {
    var stream = try zparq.RecordBatchReader.init(allocator, reader, .{ .columns = &.{ 0, 2 } });
    defer stream.deinit();
    while (try stream.nextArray()) |next| {
        var array = next;
        array.release.?(&array);
    }
}

test "[failure] - [columns]: an allocation failure at any point leaks nothing" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    try std.testing.checkAllAllocationFailures(gpa, columnsOnce, .{&reader});
}
