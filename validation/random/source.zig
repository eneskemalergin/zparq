//! The source of a case: Arrow arrays with a random schema, with which its files are compared. One
//! source in ten is invalid, and only a `sound` one must be accepted by a writer.
//!
//! Rows are numbered over all arrays, and leaves in the order of the file's columns. The path of a
//! leaf lists the children that lead to it from its top-level field. A leaf is `listed` if a row
//! can have any number of its values.

const std = @import("std");
const zparq = @import("zparq");
const random_arrays = @import("random_arrays");

const cells = @import("cells");
const Case = @import("case.zig").Case;
const Summary = @import("statistics.zig").Summary;

const Cell = cells.Cell;
const arrow = zparq.arrow;

pub const Leaf = struct { schema: *const arrow.Schema, field: usize, path: []const usize, listed: bool };

pub const Source = struct {
    schema: *const arrow.Schema,
    arrays: []const *arrow.Array,
    rows: []const usize,
    fields: []const usize,
    leaves: []const Leaf,
    sound: bool,

    pub fn make(case: *Case, nested: bool, long: bool) !Source {
        const random = case.random;
        const arena = case.arena;
        const sound = !case.oneIn(10);
        const maker: random_arrays.Maker = .{
            .arena = arena,
            .random = random,
            .longest_list = if (!long and case.oneIn(8)) 40 else 3,
            .longest_text = if (long) 3000 else 14,
            .breaks = !sound,
            .repeats = random.boolean(),
        };
        const more_than_a_block = 30_000;
        const most: usize = if (long) 200 else if (!nested and case.oneIn(100)) more_than_a_block else if (case.oneIn(20)) 2000 else 120;
        const arrays = try arena.alloc(*arrow.Array, random.intRangeAtMost(usize, 1, 4));
        const schema = try arena.create(arrow.Schema);
        schema.* = try maker.table(if (nested) random.intRangeAtMost(usize, 1, 3) else 0, arrays, most);

        var count: usize = 0;
        for (arrays) |array| count += @intCast(array.length);
        var leaves: std.ArrayList(Leaf) = .empty;
        const fields = try numbers(arena, @intCast(schema.n_children));
        for (fields) |field| try addLeaves(arena, &leaves, .{ .schema = schema.children.?[field], .field = field, .path = &.{}, .listed = false });
        return .{ .schema = schema, .arrays = arrays, .rows = try numbers(arena, count), .fields = fields, .leaves = leaves.items, .sound = sound };
    }

    fn addLeaves(arena: std.mem.Allocator, leaves: *std.ArrayList(Leaf), place: Leaf) !void {
        if (place.schema.n_children == 0) return leaves.append(arena, place);
        const listed = place.listed or cells.kindOf(place.schema) == .list;
        for (0..@intCast(place.schema.n_children)) |i| {
            const path = try std.mem.concat(arena, usize, &.{ place.path, &.{i} });
            try addLeaves(arena, leaves, .{ .schema = place.schema.children.?[i], .field = place.field, .path = path, .listed = listed });
        }
    }

    fn numbers(arena: std.mem.Allocator, count: usize) ![]const usize {
        const list = try arena.alloc(usize, count);
        for (list, 0..) |*number, i| number.* = i;
        return list;
    }

    pub fn typeOf(source: Source, number: usize) *const arrow.Schema {
        return source.schema.children.?[number];
    }

    pub fn firstLeaf(source: Source, number: usize) usize {
        return for (source.leaves, 0..) |leaf, i| {
            if (leaf.field == number) break i;
        } else unreachable;
    }

    pub fn cell(source: Source, row: usize, number: usize) Cell {
        var left = row;
        for (source.arrays) |array| {
            const length: usize = @intCast(array.length);
            if (left < length) return (Cell{ .schema = source.schema, .array = array, .index = @as(usize, @intCast(array.offset)) + left }).child(number);
            left -= length;
        }
        unreachable;
    }

    pub fn value(source: Source, row: usize, leaf: Leaf) ?Cell {
        var place = source.cell(row, leaf.field);
        for (leaf.path) |k| {
            if (place.isNull()) return null;
            place = place.child(k);
        }
        return if (place.isNull()) null else place;
    }

    pub fn summarize(source: Source, leaf: Leaf, first: usize, count: usize) Summary {
        var summary: Summary = .{};
        for (first..first + count) |row| source.cell(row, leaf.field).visit(leaf.path, &summary);
        return summary;
    }

    pub fn write(source: Source, case: *Case, writer: anytype, ends_group: []const bool) !void {
        const longest = case.usually(std.math.maxInt(usize), 1, 200);
        for (source.arrays, 0..) |array, i| {
            const length: usize = @intCast(array.length);
            var row: usize = 0;
            while (row < length) {
                var slice = array.*;
                slice.offset += @intCast(row);
                slice.length = @intCast(@min(length - row, 1 + case.random.uintLessThan(usize, longest)));
                if (slice.length != array.length) slice.null_count = -1;
                try writer.writeArray(&slice);
                row += @intCast(slice.length);
            }
            if (@TypeOf(writer) == *zparq.writer.RecordWriter and ends_group[i]) try writer.flush();
        }
        try writer.finish();
    }
};
