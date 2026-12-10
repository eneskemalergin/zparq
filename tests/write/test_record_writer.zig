//! Record writer: Arrow struct rows written as row groups, from raw buffers,
//! from a reader's Arrow stream, and from an Arrow stream of a fixture.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

const Arrow = zparq.arrow;

/// The fields of a nested struct in raw Arrow buffers: lists with null and empty
/// rows, nullable elements, a map with a null value, and a nullable struct with a
/// required child.
const Input = struct {
    id_values: [4]i64 = .{ 1, 2, 3, 4 },
    tags_validity: [1]u8 = .{0x0E},
    tags_offsets: [5]i32 = .{ 0, 0, 0, 2, 3 },
    tags_element_validity: [1]u8 = .{0x05},
    tags_element_offsets: [4]i32 = .{ 0, 1, 1, 2 },
    tags_element_data: [2]u8 = .{ 'a', 'b' },
    pairs_validity: [1]u8 = .{0x0D},
    pairs_offsets: [5]i32 = .{ 0, 1, 1, 1, 3 },
    pairs_key_offsets: [4]i32 = .{ 0, 1, 2, 3 },
    pairs_key_data: [3]u8 = .{ 'x', 'y', 'z' },
    pairs_value_validity: [1]u8 = .{0x05},
    pairs_values: [3]i64 = .{ 1, 0, 3 },
    point_validity: [1]u8 = .{0x0D},
    point_x_validity: [1]u8 = .{0x0B},
    point_x: [4]f64 = .{ 1.5, 0, 0, 4.5 },
    point_y: [4]f64 = .{ 2.5, 0, 3.5, 5.5 },
};

/// Builds the Arrow schema and array of `Input`: id (required int64), tags
/// (nullable list of nullable strings), pairs (nullable map of string to
/// nullable int64), and point (nullable struct of a nullable and a required
/// double). `Built` holds the schema and the array, which point into it, so
/// the caller keeps it in place.
const Built = struct {
    id: Arrow.Schema = .{},
    tags_field: Arrow.Schema = .{},
    tag_element: Arrow.Schema = .{},
    pairs_field: Arrow.Schema = .{},
    entries: Arrow.Schema = .{},
    key: Arrow.Schema = .{},
    value: Arrow.Schema = .{},
    point_field: Arrow.Schema = .{},
    point_x: Arrow.Schema = .{},
    point_y: Arrow.Schema = .{},
    root: Arrow.Schema = .{},
    top_children: [4]*Arrow.Schema = undefined,
    tags_children: [1]*Arrow.Schema = undefined,
    pairs_children: [1]*Arrow.Schema = undefined,
    entries_children: [2]*Arrow.Schema = undefined,
    point_children: [2]*Arrow.Schema = undefined,

    id_array: Arrow.Array = .{},
    tag_element_array: Arrow.Array = .{},
    tags_array: Arrow.Array = .{},
    key_array: Arrow.Array = .{},
    value_array: Arrow.Array = .{},
    entries_array: Arrow.Array = .{},
    pairs_array: Arrow.Array = .{},
    point_x_array: Arrow.Array = .{},
    point_y_array: Arrow.Array = .{},
    point_array: Arrow.Array = .{},
    top_children_arrays: [4]*Arrow.Array = undefined,
    tags_children_arrays: [1]*Arrow.Array = undefined,
    pairs_children_arrays: [1]*Arrow.Array = undefined,
    entries_children_arrays: [2]*Arrow.Array = undefined,
    point_children_arrays: [2]*Arrow.Array = undefined,
    root_array: Arrow.Array = .{},

    buffers_id: [2]?*const anyopaque = .{ null, undefined },
    buffers_tags: [2]?*const anyopaque = .{ undefined, undefined },
    buffers_tag_element: [3]?*const anyopaque = .{ undefined, undefined, undefined },
    buffers_pairs: [2]?*const anyopaque = .{ undefined, undefined },
    buffers_key: [3]?*const anyopaque = .{ null, undefined, undefined },
    buffers_value: [2]?*const anyopaque = .{ undefined, undefined },
    buffers_entries: [1]?*const anyopaque = .{null},
    buffers_point: [1]?*const anyopaque = .{undefined},
    buffers_x: [2]?*const anyopaque = .{ undefined, undefined },
    buffers_y: [2]?*const anyopaque = .{ null, undefined },

    /// Builds the schema and the struct array of `input` into this value. The
    /// value must not move afterwards.
    fn build(built: *Built, input: *const Input) void {
        built.id = .{ .format = "l", .name = "id", .flags = 0 };
        built.buffers_id = .{ null, &input.id_values };
        built.id_array = .{ .length = 4, .null_count = 0, .n_buffers = 2, .buffers = &built.buffers_id };

        built.tag_element = .{ .format = "u", .name = "element", .flags = 2 };
        built.buffers_tag_element = .{ &input.tags_element_validity, &input.tags_element_offsets, &input.tags_element_data };
        built.tag_element_array = .{ .length = 3, .null_count = 1, .n_buffers = 3, .buffers = &built.buffers_tag_element };
        built.tags_field = .{ .format = "+l", .name = "tags", .flags = 2, .n_children = 1 };
        built.tags_children = .{&built.tag_element};
        built.tags_field.children = &built.tags_children;
        built.tags_children_arrays = .{&built.tag_element_array};
        built.tags_array = .{ .length = 4, .null_count = 1, .n_buffers = 2, .n_children = 1 };
        built.buffers_tags = .{ &input.tags_validity, &input.tags_offsets };
        built.tags_array.buffers = &built.buffers_tags;
        built.tags_array.children = &built.tags_children_arrays;

        built.key = .{ .format = "u", .name = "key", .flags = 0 };
        built.buffers_key = .{ null, &input.pairs_key_offsets, &input.pairs_key_data };
        built.key_array = .{ .length = 3, .n_buffers = 3, .buffers = &built.buffers_key };
        built.value = .{ .format = "l", .name = "value", .flags = 2 };
        built.buffers_value = .{ &input.pairs_value_validity, &input.pairs_values };
        built.value_array = .{ .length = 3, .null_count = 1, .n_buffers = 2, .buffers = &built.buffers_value };
        built.entries = .{ .format = "+s", .name = "entries", .flags = 0, .n_children = 2 };
        built.entries_children = .{ &built.key, &built.value };
        built.entries.children = &built.entries_children;
        built.entries_children_arrays = .{ &built.key_array, &built.value_array };
        built.entries_array = .{ .length = 3, .n_buffers = 1, .n_children = 2 };
        built.buffers_entries = .{null};
        built.entries_array.buffers = &built.buffers_entries;
        built.entries_array.children = &built.entries_children_arrays;
        built.pairs_field = .{ .format = "+m", .name = "pairs", .flags = 2, .n_children = 1 };
        built.pairs_children = .{&built.entries};
        built.pairs_field.children = &built.pairs_children;
        built.pairs_children_arrays = .{&built.entries_array};
        built.pairs_array = .{ .length = 4, .null_count = 1, .n_buffers = 2, .n_children = 1 };
        built.buffers_pairs = .{ &input.pairs_validity, &input.pairs_offsets };
        built.pairs_array.buffers = &built.buffers_pairs;
        built.pairs_array.children = &built.pairs_children_arrays;

        built.point_x = .{ .format = "g", .name = "x", .flags = 2 };
        built.buffers_x = .{ &input.point_x_validity, &input.point_x };
        built.point_x_array = .{ .length = 4, .null_count = 1, .n_buffers = 2, .buffers = &built.buffers_x };
        built.point_y = .{ .format = "g", .name = "y", .flags = 0 };
        built.buffers_y = .{ null, &input.point_y };
        built.point_y_array = .{ .length = 4, .n_buffers = 2, .buffers = &built.buffers_y };
        built.point_field = .{ .format = "+s", .name = "point", .flags = 2, .n_children = 2 };
        built.point_children = .{ &built.point_x, &built.point_y };
        built.point_field.children = &built.point_children;
        built.point_children_arrays = .{ &built.point_x_array, &built.point_y_array };
        built.point_array = .{ .length = 4, .null_count = 1, .n_buffers = 1, .n_children = 2 };
        built.buffers_point = .{&input.point_validity};
        built.point_array.buffers = &built.buffers_point;
        built.point_array.children = &built.point_children_arrays;

        built.top_children = .{ &built.id, &built.tags_field, &built.pairs_field, &built.point_field };
        built.root = .{ .format = "+s", .name = "", .flags = 0, .n_children = 4 };
        built.root.children = &built.top_children;
        built.top_children_arrays = .{ &built.id_array, &built.tags_array, &built.pairs_array, &built.point_array };
        built.root_array = .{ .length = 4, .n_buffers = 1, .n_children = 4 };
        built.root_array.children = &built.top_children_arrays;
    }
};

/// Appends the rows of a struct array as text, one line per root record.
fn dumpRows(schema: *const Arrow.Schema, array: *const Arrow.Array, out: *std.Io.Writer) !void {
    for (0..@intCast(array.length)) |row| {
        try dumpValue(schema, array, row, out);
        try out.writeByte('\n');
    }
}

/// Appends one value of `array` at logical index `row`, by its Arrow format.
fn dumpValue(schema: *const Arrow.Schema, array: *const Arrow.Array, row: usize, out: *std.Io.Writer) !void {
    const physical = @as(usize, @intCast(array.offset)) + row;
    const format = std.mem.span(schema.format.?);
    if (array.buffers) |buffers| if (array.n_buffers > 0) if (buffers[0]) |raw| {
        const bitmap: [*]const u8 = @ptrCast(raw);
        if ((bitmap[physical >> 3] >> @intCast(physical & 7)) & 1 == 0) return out.writeByte('~');
    };
    if (std.mem.eql(u8, format, "+s")) {
        try out.writeByte('{');
        for (0..@intCast(schema.n_children)) |i| {
            if (i != 0) try out.writeAll(", ");
            try dumpValue(schema.children.?[i], array.children.?[i], physical, out);
        }
        return out.writeByte('}');
    }
    if (std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+L") or std.mem.eql(u8, format, "+m")) {
        const offsets: [*]const u8 = @ptrCast(array.buffers.?[1].?);
        const wide = std.mem.eql(u8, format, "+L");
        const begin = support.offsetAt(offsets, physical, wide);
        const end = support.offsetAt(offsets, physical + 1, wide);
        try out.writeByte('[');
        for (begin..end) |element| {
            if (element != begin) try out.writeAll(", ");
            try dumpValue(schema.children.?[0], array.children.?[0], element, out);
        }
        return out.writeByte(']');
    }
    if (std.mem.eql(u8, format, "u") or std.mem.eql(u8, format, "z") or std.mem.eql(u8, format, "U") or std.mem.eql(u8, format, "Z")) {
        const offsets: [*]const u8 = @ptrCast(array.buffers.?[1].?);
        const data: [*]const u8 = @ptrCast(array.buffers.?[2].?);
        const wide = format[0] == 'U' or format[0] == 'Z';
        const begin = support.offsetAt(offsets, physical, wide);
        const end = support.offsetAt(offsets, physical + 1, wide);
        return out.print("\"{s}\"", .{data[begin..end]});
    }
    if (std.mem.eql(u8, format, "vu") or std.mem.eql(u8, format, "vz")) {
        const views: [*]const u8 = @ptrCast(array.buffers.?[1].?);
        const view = views[physical * 16 ..][0..16];
        const length: usize = @intCast(std.mem.readInt(i32, view[0..4], .little));
        if (length <= 12) return out.print("\"{s}\"", .{view[4..][0..length]});
        const index: usize = @intCast(std.mem.readInt(i32, view[8..12], .little));
        const at: usize = @intCast(std.mem.readInt(i32, view[12..16], .little));
        const data: [*]const u8 = @ptrCast(array.buffers.?[2 + index].?);
        return out.print("\"{s}\"", .{data[at..][0..length]});
    }
    if (std.mem.eql(u8, format, "b")) {
        const data: [*]const u8 = @ptrCast(array.buffers.?[1].?);
        return out.writeAll(if ((data[physical >> 3] >> @intCast(physical & 7)) & 1 == 1) "true" else "false");
    }
    const width = support.fixedWidth(format);
    const data: [*]const u8 = @ptrCast(array.buffers.?[1].?);
    try out.print("0x{x}", .{data[physical * width ..][0..width]});
}

/// The text of every row of a struct array, read through `dumpRows`.
fn dumpAll(allocator: std.mem.Allocator, schema: *const Arrow.Schema, array: *const Arrow.Array) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();
    try dumpRows(schema, array, &out.writer);
    return out.toOwnedSlice();
}

/// Writes `array` (after the optional row slice in `first`..`first+count`) to a
/// Parquet file in memory with the given options, and returns the file bytes.
fn writeRows(allocator: std.mem.Allocator, schema: *const Arrow.Schema, slices: []const Arrow.Array, options: zparq.writer.RecordWriterOptions) !std.Io.Writer.Allocating {
    var output: std.Io.Writer.Allocating = .init(allocator);
    errdefer output.deinit();
    var writer = try zparq.writer.RecordWriter.init(allocator, &output.writer, schema, options);
    defer writer.deinit();
    for (slices) |*slice| try writer.writeArray(slice);
    try writer.finish();
    return output;
}

/// Reads every row group of `bytes` as record arrays, and returns their rows as text.
fn readBack(allocator: std.mem.Allocator, bytes: []const u8, groups: *std.ArrayList(usize)) ![]u8 {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();
    for (0..reader.metadata.row_groups.len) |group| {
        var result = try zparq.readRowGroup(allocator, &reader, group);
        defer result.deinit();
        try groups.append(allocator, @intCast(reader.metadata.row_groups[group].num_rows));
        try dumpRows(&result.schema, &result.array, &out.writer);
    }
    return out.toOwnedSlice();
}

test "[unit] - [record writer]: nested rows round trip to the same values" {
    var input: Input = .{};
    var built: Built = .{};
    built.build(&input);
    const expected = try dumpAll(gpa, &built.root, &built.root_array);
    defer gpa.free(expected);
    var output = try writeRows(gpa, &built.root, &.{built.root_array}, .{});
    defer output.deinit();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expectEqualSlices(usize, &.{4}, groups.items);
}

test "[regression] - [record writer]: the parts of a map have the names that Parquet gives them" {
    var input: Input = .{};
    var built: Built = .{};
    built.build(&input);
    built.key.name = "keys";
    built.value.name = "values";
    var output = try writeRows(gpa, &built.root, &.{built.root_array}, .{});
    defer output.deinit();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expect(reader.findColumn("pairs.key_value.key") != null);
    try std.testing.expect(reader.findColumn("pairs.key_value.value") != null);
}

test "[unit] - [record writer]: slices of one struct array keep their rows and cut groups at records" {
    var input: Input = .{};
    var built: Built = .{};
    built.build(&input);
    const expected = try dumpAll(gpa, &built.root, &built.root_array);
    defer gpa.free(expected);
    // Records 0, 1 and 2, then 3, written as slices: the row limit of three cuts the groups.
    var slices: [3]Arrow.Array = .{ built.root_array, built.root_array, built.root_array };
    slices[0].offset = 0;
    slices[0].length = 1;
    slices[1].offset = 1;
    slices[1].length = 2;
    slices[2].offset = 3;
    slices[2].length = 1;
    var output = try writeRows(gpa, &built.root, &slices, .{ .max_group_rows = 3 });
    defer output.deinit();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expectEqualSlices(usize, &.{ 3, 1 }, groups.items);
}

test "[unit] - [record writer]: flush ends a row group at the records written so far" {
    var input: Input = .{};
    var built: Built = .{};
    built.build(&input);
    const expected = try dumpAll(gpa, &built.root, &built.root_array);
    defer gpa.free(expected);
    // Records 0 and 1, a flush, a flush with nothing buffered, then records 2 and 3.
    var first = built.root_array;
    first.length = 2;
    var second = built.root_array;
    second.offset = 2;
    second.length = 2;
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &output.writer, &built.root, .{});
    defer writer.deinit();
    try writer.writeArray(&first);
    try writer.flush();
    try writer.flush();
    try writer.writeArray(&second);
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.flush());
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expectEqualSlices(usize, &.{ 2, 2 }, groups.items);
}

test "[unit] - [record writer]: the byte limit cuts groups between records" {
    var input: Input = .{};
    var built: Built = .{};
    built.build(&input);
    const expected = try dumpAll(gpa, &built.root, &built.root_array);
    defer gpa.free(expected);
    // Records 0 and 1 together fit in 128 logical bytes; records 2 and 3 each
    // need a group of their own.
    var output = try writeRows(gpa, &built.root, &.{built.root_array}, .{ .max_group_bytes = 128 });
    defer output.deinit();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expectEqualSlices(usize, &.{ 2, 1, 1 }, groups.items);
}

test "[failure] - [record writer]: a group limit of zero is refused before the magic is written" {
    var input: Input = .{};
    var built: Built = .{};
    built.build(&input);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    for ([_]zparq.writer.RecordWriterOptions{ .{ .max_group_rows = 0 }, .{ .max_group_bytes = 0 }, .{ .max_group_rows = std.math.maxInt(usize) } }) |options| {
        try std.testing.expectError(error.InvalidOptions, zparq.writer.RecordWriter.init(gpa, &output.writer, &built.root, options));
    }
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "[failure] - [record writer]: a record larger than the group limit fails the writer" {
    var input: Input = .{};
    var built: Built = .{};
    built.build(&input);
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &built.root, .{ .max_group_bytes = 8 });
    defer writer.deinit();
    try std.testing.expectError(error.GroupTooLarge, writer.writeArray(&built.root_array));
    try std.testing.expectError(error.InvalidState, writer.finish());
}

test "[failure] - [record writer]: a null in a required field is refused" {
    var input: Input = .{};
    var built: Built = .{};
    built.build(&input);
    // Null out required y of the first record, whose point is valid.
    var point_y_validity = [1]u8{0x0E};
    built.buffers_y[0] = &point_y_validity;
    built.point_y_array.null_count = 1;
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &built.root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&built.root_array));
}

test "[unit] - [record writer]: large strings and large lists with 64-bit offsets round trip" {
    // A large string column ("U") and a large list ("+L") of int32, both with 64-bit offsets.
    const words_offsets = [_]i64{ 0, 2, 2, 4 };
    const words_data = [_]u8{ 'a', 'b', 0xC3, 0xA9 };
    const list_offsets = [_]i64{ 0, 2, 2, 3 };
    const items = [_]i32{ 1, 2, 3 };
    const words_buffers = [_]?*const anyopaque{ null, &words_offsets, &words_data };
    const items_buffers = [_]?*const anyopaque{ null, &items };
    const list_buffers = [_]?*const anyopaque{ null, &list_offsets };
    var words: Arrow.Schema = .{ .format = "U", .name = "words", .flags = 0 };
    var element: Arrow.Schema = .{ .format = "i", .name = "item", .flags = 0 };
    var list: Arrow.Schema = .{ .format = "+L", .name = "items", .flags = 0, .n_children = 1 };
    var list_children = [_]*Arrow.Schema{&element};
    list.children = &list_children;
    var children = [_]*Arrow.Schema{ &words, &list };
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 2, .children = &children };
    var words_array: Arrow.Array = .{ .length = 3, .n_buffers = 3, .buffers = &words_buffers };
    var items_array: Arrow.Array = .{ .length = 3, .n_buffers = 2, .buffers = &items_buffers };
    var list_array: Arrow.Array = .{ .length = 3, .n_buffers = 2, .buffers = &list_buffers };
    var list_children_arrays = [_]*Arrow.Array{&items_array};
    list_array.n_children = 1;
    list_array.children = &list_children_arrays;
    var child_arrays = [_]*Arrow.Array{ &words_array, &list_array };
    var root_array: Arrow.Array = .{ .length = 3, .n_buffers = 1, .n_children = 2, .children = &child_arrays };
    const expected = try dumpAll(gpa, &root, &root_array);
    defer gpa.free(expected);
    var output = try writeRows(gpa, &root, &.{root_array}, .{});
    defer output.deinit();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
}

test "[unit] - [record writer]: string and binary views round trip to the same values" {
    // Row 0 is inline, row 1 is null, row 2 names the start of the first data
    // buffer, and row 3 names a range of the second.
    const validity = [_]u8{0x0d};
    var views: [64]u8 = @splat(0);
    std.mem.writeInt(i32, views[0..4], 3, .little);
    @memcpy(views[4..7], "abc");
    std.mem.writeInt(i32, views[32..36], 18, .little);
    @memcpy(views[36..40], "0123");
    std.mem.writeInt(i32, views[48..52], 19, .little);
    @memcpy(views[52..56], "SECO");
    std.mem.writeInt(i32, views[56..60], 1, .little);
    std.mem.writeInt(i32, views[60..64], 5, .little);
    const first = "0123456789abcdefgh";
    const second = "xxxxxSECOND-buffer-value";
    const sizes = [_]i64{ first.len, second.len };
    const buffers = [_]?*const anyopaque{ &validity, &views, first, second, &sizes };
    var text: Arrow.Schema = .{ .format = "vu", .name = "text", .flags = 2 };
    var blob: Arrow.Schema = .{ .format = "vz", .name = "blob", .flags = 2 };
    var children = [_]*Arrow.Schema{ &text, &blob };
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 2, .children = &children };
    var text_array: Arrow.Array = .{ .length = 4, .null_count = 1, .n_buffers = 5, .buffers = &buffers };
    var blob_array: Arrow.Array = .{ .length = 4, .null_count = 1, .n_buffers = 5, .buffers = &buffers };
    var child_arrays = [_]*Arrow.Array{ &text_array, &blob_array };
    var root_array: Arrow.Array = .{ .length = 4, .n_buffers = 1, .n_children = 2, .children = &child_arrays };
    const expected = try dumpAll(gpa, &root, &root_array);
    defer gpa.free(expected);
    try std.testing.expectEqualStrings(
        "{\"abc\", \"abc\"}\n{~, ~}\n{\"0123456789abcdefgh\", \"0123456789abcdefgh\"}\n{\"SECOND-buffer-value\", \"SECOND-buffer-value\"}\n",
        expected,
    );
    var output = try writeRows(gpa, &root, &.{root_array}, .{});
    defer output.deinit();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
}

test "[failure] - [record writer]: a view that names bytes past its data buffer is refused" {
    const validity = [_]u8{0x0f};
    var views: [16]u8 = @splat(0);
    std.mem.writeInt(i32, views[0..4], 18, .little);
    @memcpy(views[4..8], "0123");
    std.mem.writeInt(i32, views[12..16], 4, .little);
    const data = "0123456789abcdefgh";
    const sizes = [_]i64{data.len};
    const buffers = [_]?*const anyopaque{ &validity, &views, data, &sizes };
    var text: Arrow.Schema = .{ .format = "vu", .name = "text", .flags = 2 };
    var children = [_]*Arrow.Schema{&text};
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var text_array: Arrow.Array = .{ .length = 1, .n_buffers = 4, .buffers = &buffers };
    var child_arrays = [_]*Arrow.Array{&text_array};
    var root_array: Arrow.Array = .{ .length = 1, .n_buffers = 1, .n_children = 1, .children = &child_arrays };
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));
}

test "[failure] - [record writer]: a string that is not UTF-8 is refused" {
    const offsets = [_]i32{ 0, 2 };
    const data = [_]u8{ 0xff, 0xfe };
    const buffers = [_]?*const anyopaque{ null, &offsets, &data };
    var text: Arrow.Schema = .{ .format = "u", .name = "text", .flags = 0 };
    var children = [_]*Arrow.Schema{&text};
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var text_array: Arrow.Array = .{ .length = 1, .n_buffers = 3, .buffers = &buffers };
    var child_arrays = [_]*Arrow.Array{&text_array};
    var root_array: Arrow.Array = .{ .length = 1, .n_buffers = 1, .n_children = 1, .children = &child_arrays };
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));
}

test "[failure] - [record writer]: a dictionary-encoded field is refused" {
    var values: Arrow.Schema = .{ .format = "u", .name = "values", .flags = 0 };
    var child: Arrow.Schema = .{ .format = "i", .name = "code", .flags = 2, .dictionary = &values };
    var children = [_]*Arrow.Schema{&child};
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    try std.testing.expectError(error.UnsupportedFormat, zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &root, .{}));
}

test "[failure] - [record writer]: unsupported Arrow formats are refused by name" {
    const formats = [_][:0]const u8{ "n", "tss:", "tdm", "tts", "d:38,10,256", "+w:4", "+u", "c:", "tDs", "tDn", "tiM", "tiD", "tin", "+r", "+vl", "+vL" };
    for (formats) |format| {
        var child: Arrow.Schema = .{ .format = format.ptr, .name = "value", .flags = 2 };
        var children = [_]*Arrow.Schema{&child};
        var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
        var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
        defer sink_bytes.deinit();
        try std.testing.expectError(error.UnsupportedFormat, zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &root, .{}));
    }
}

/// Arrow field metadata with one pair, `ARROW:extension:name` set to `name`.
fn extensionMetadata(comptime name: []const u8) []const u8 {
    const key = "ARROW:extension:name";
    return std.mem.toBytes(@as(i32, 1)) ++ std.mem.toBytes(@as(i32, key.len)) ++ key ++ std.mem.toBytes(@as(i32, name.len)) ++ name;
}

test "[unit] - [record writer]: JSON, ENUM, and BSON extensions round trip with their annotations" {
    const doc_metadata = comptime extensionMetadata("arrow.json");
    const kind_metadata = comptime extensionMetadata("parquet.enum");
    const blob_metadata = comptime extensionMetadata("parquet.bson");
    var doc: Arrow.Schema = .{ .format = "u", .name = "doc", .flags = 0, .metadata = doc_metadata.ptr };
    var kind: Arrow.Schema = .{ .format = "u", .name = "kind", .flags = 0, .metadata = kind_metadata.ptr };
    var blob: Arrow.Schema = .{ .format = "z", .name = "blob", .flags = 0, .metadata = blob_metadata.ptr };
    var children = [_]*Arrow.Schema{ &doc, &kind, &blob };
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 3, .children = &children };
    const doc_offsets = [_]i32{ 0, 2, 4 };
    const kind_offsets = [_]i32{ 0, 3, 3 };
    const blob_offsets = [_]i32{ 0, 2, 3 };
    const doc_buffers = [_]?*const anyopaque{ null, &doc_offsets, "{}[]" };
    const kind_buffers = [_]?*const anyopaque{ null, &kind_offsets, "red" };
    const blob_buffers = [_]?*const anyopaque{ null, &blob_offsets, "\xff\x00\x7f" };
    var doc_array: Arrow.Array = .{ .length = 2, .n_buffers = 3, .buffers = &doc_buffers };
    var kind_array: Arrow.Array = .{ .length = 2, .n_buffers = 3, .buffers = &kind_buffers };
    var blob_array: Arrow.Array = .{ .length = 2, .n_buffers = 3, .buffers = &blob_buffers };
    var child_arrays = [_]*Arrow.Array{ &doc_array, &kind_array, &blob_array };
    const root_array: Arrow.Array = .{ .length = 2, .n_buffers = 1, .n_children = 3, .children = &child_arrays };

    var output = try writeRows(gpa, &root, &.{root_array}, .{});
    defer output.deinit();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const written = reader.metadata.schema;
    try std.testing.expectEqual(@as(?zparq.ConvertedType, .json), written[1].converted_type);
    try std.testing.expectEqual(@as(?zparq.ConvertedType, .@"enum"), written[2].converted_type);
    try std.testing.expectEqual(@as(?zparq.ConvertedType, .bson), written[3].converted_type);
    var docs = try reader.readColumn(gpa, 0, 0, .{});
    defer docs.deinit(gpa);
    try std.testing.expectEqualStrings("{}", docs.byteArray(0));
    try std.testing.expectEqualStrings("[]", docs.byteArray(1));
    var blobs = try reader.readColumn(gpa, 0, 2, .{});
    defer blobs.deinit(gpa);
    try std.testing.expectEqualStrings("\xff\x00", blobs.byteArray(0));
    try std.testing.expectEqualStrings("\x7f", blobs.byteArray(1));
}

test "[failure] - [record writer]: an extension on the wrong storage type is refused" {
    const metadata = comptime extensionMetadata("arrow.json");
    var child: Arrow.Schema = .{ .format = "z", .name = "doc", .flags = 0, .metadata = metadata.ptr };
    var children = [_]*Arrow.Schema{&child};
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    try std.testing.expectError(error.InvalidSchema, zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &root, .{}));
}

test "[unit] - [record writer]: an allocation failure at every point leaves no leak" {
    var input: Input = .{};
    var built: Built = .{};
    built.build(&input);
    try std.testing.checkAllAllocationFailures(gpa, writeOnce, .{ &built.root, &built.root_array });
}

fn writeOnce(allocator: std.mem.Allocator, schema: *const Arrow.Schema, array: *const Arrow.Array) !void {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.RecordWriter.init(allocator, &output.writer, schema, .{ .max_group_rows = 2 });
    defer writer.deinit();
    try writer.writeArray(array);
    try writer.finish();
}

test "[unit] - [record writer]: a reader's Arrow stream round trips through writeStream" {
    var source = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer source.deinit();
    const expected = try streamText(gpa, &source);
    defer gpa.free(expected);
    var stream = try streamOf(&source);
    defer if (stream.release) |release| release(&stream);
    var schema: Arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer if (schema.release) |release| release(&schema);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.writeStream(&stream);
    try writer.finish();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
}

/// The rows of `case_types.parquet` as `dumpRows` prints them, from the values
/// of its recipe in `tools/fixtures.py`: a struct of BOOLEAN, int8, uint16, and
/// 3-byte binary; a list of BOOLEAN; a map from strings to lists of int32; and
/// decimal(9, 2) and decimal(18, 3) stored as INT32 and INT64, as decimal128.
const case_types_rows =
    \\{{true, 0x80, 0xffff, 0x616263}, [true, ~, false], [{"a", [0x01000000, 0x02000000]}, {"b", ~}], 0xeb32a4f8ffffffffffffffffffffffff, 0xb20ccf59b46449feffffffffffffffff}
    \\{~, ~, ~, ~, ~}
    \\{{~, 0x7f, ~, ~}, [], [], 0x01000000000000000000000000000000, 0x01000000000000000000000000000000}
    \\{{false, ~, 0x0000, 0x78797a}, [false], [{"c", [~, 0x03000000]}, {"d", []}], 0xffc99a3b000000000000000000000000, 0xffff63a7b3b6e00d0000000000000000}
    \\
;

test "[unit] - [record writer]: nested BOOLEAN, small integers, binary, maps of lists, and integer decimals read and round trip" {
    var source = try zparq.openBuffer(gpa, support.fixtures.case_types, .{});
    defer source.deinit();
    const read = try streamText(gpa, &source);
    defer gpa.free(read);
    try std.testing.expectEqualStrings(case_types_rows, read);
    var stream = try streamOf(&source);
    defer if (stream.release) |release| release(&stream);
    var schema: Arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer if (schema.release) |release| release(&schema);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.writeStream(&stream);
    try writer.finish();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const written = try readBack(gpa, output.written(), &groups);
    defer gpa.free(written);
    try std.testing.expectEqualStrings(case_types_rows, written);
}

/// A stream of the reader's batches over every field, as the reader exports them.
fn streamOf(source: *zparq.Reader) !Arrow.Stream {
    const records = try zparq.RecordBatchReader.init(gpa, source, .{});
    return Arrow.exportRecordStream(records);
}

/// The text of every row of every batch of `source`, read through its own stream.
fn streamText(allocator: std.mem.Allocator, source: *zparq.Reader) ![]u8 {
    var stream = try streamOf(source);
    defer if (stream.release) |release| release(&stream);
    var schema: Arrow.Schema = .{};
    _ = stream.get_schema.?(&stream, &schema);
    defer if (schema.release) |release| release(&schema);
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();
    while (true) {
        var array: Arrow.Array = .{};
        if (stream.get_next.?(&stream, &array) != 0) return error.StreamFailed;
        if (array.release == null) break;
        defer if (array.release) |release| release(&array);
        try dumpRows(&schema, &array, &out.writer);
    }
    return out.toOwnedSlice();
}

/// Writes the records of `bytes` through the record writer with `options`,
/// then writes that file's columns again, read whole, through `Writer.appendLeaf`
/// and `appendColumn` with the same options and row groups, and expects the same
/// bytes: the record writer's nested leaves take the `appendEntries` path, which
/// cuts and writes pages as `appendLeaf` does.
fn expectLeafPathBytes(bytes: []const u8, options: zparq.writer.RecordWriterOptions) !void {
    var source = try zparq.openBuffer(gpa, bytes, .{});
    defer source.deinit();
    var stream = try streamOf(&source);
    defer if (stream.release) |release| release(&stream);
    var schema: Arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer if (schema.release) |release| release(&schema);
    var direct: std.Io.Writer.Allocating = .init(gpa);
    defer direct.deinit();
    {
        var writer = try zparq.writer.RecordWriter.init(gpa, &direct.writer, &schema, options);
        defer writer.deinit();
        try writer.writeStream(&stream);
        try writer.finish();
    }
    var written = try zparq.openBuffer(gpa, direct.written(), .{});
    defer written.deinit();
    var reference: std.Io.Writer.Allocating = .init(gpa);
    defer reference.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &reference.writer, written.metadata.schema, options.writer);
    defer writer.deinit();
    for (written.metadata.row_groups, 0..) |group, index| {
        try writer.beginRowGroup(@intCast(group.num_rows));
        for (written.metadata.columns, 0..) |column, leaf| {
            var batch = try written.readColumn(gpa, index, leaf, .{});
            defer batch.deinit(gpa);
            if (column.max_definition_level <= 1 and column.max_repetition_level == 0) {
                try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = batch.len });
            } else {
                try writer.appendLeaf(&batch);
            }
            try writer.endColumn();
        }
    }
    try writer.finish();
    try std.testing.expectEqualSlices(u8, reference.written(), direct.written());
}

test "[unit] - [record writer]: nested leaves write the bytes of the leaf path under every option" {
    const option_cases = [_]zparq.writer.RecordWriterOptions{
        .{},
        .{ .max_group_rows = 2 },
        .{ .writer = .{ .page_version = .v2 } },
        .{ .writer = .{ .dictionary = .off } },
        .{ .writer = .{ .dictionary = .all } },
        // A dictionary bound this small ends dictionary encoding after the first page.
        .{ .writer = .{ .dictionary = .all, .max_dictionary_page_bytes = 8, .max_page_rows = 2 } },
        .{ .writer = .{ .dictionary = .off, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_length_byte_array, .float = .byte_stream_split } } },
        .{ .writer = .{ .dictionary = .off, .encodings = .{ .integer = .byte_stream_split, .byte_array = .delta_byte_array } } },
        .{ .writer = .{ .compression = .snappy } },
        .{ .writer = .{ .compression = .zstd, .page_version = .v2 } },
        .{ .writer = .{ .checksums = false, .statistics = false, .page_index = false } },
        // The policy `auto` counts on the rows to come, which only `Writer` is told.
        .{ .writer = .{ .max_page_rows = 1, .dictionary = .byte_arrays } },
        .{ .writer = .{ .dictionary = .off, .max_page_bytes = 48 } },
    };
    const sources = [_][]const u8{ support.fixtures.nested, support.fixtures.nested_strings, support.fixtures.struct_list };
    for (sources) |bytes| {
        for (option_cases) |options| try expectLeafPathBytes(bytes, options);
    }
}

test "[failure] - [record writer]: a stream of another shape is refused" {
    var other = try zparq.openBuffer(gpa, support.fixtures.nested_strings, .{});
    defer other.deinit();
    var stream = try streamOf(&other);
    defer if (stream.release) |release| release(&stream);
    var source = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer source.deinit();
    var records = try zparq.RecordBatchReader.init(gpa, &source, .{});
    defer records.deinit();
    var schema = try records.arrowSchema();
    defer if (schema.release) |release| release(&schema);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidSchema, writer.writeStream(&stream));
}

/// Flat records in raw Arrow buffers: a required int64 `id` and a nullable UTF-8
/// `name` whose second row is null. Row costs: 8 + 3 + 4 + 2 = 17 bytes for
/// row 0 ("ab"), 8 + 3 + 4 = 15 for row 1 (null), and 8 + 3 + 4 + 3 = 18 for
/// row 2 ("xyz").
const FlatInput = struct {
    id_values: [3]i64 = .{ 10, 20, 30 },
    id_validity: [1]u8 = .{0x07},
    name_validity: [1]u8 = .{0x05},
    name_offsets: [4]i32 = .{ 0, 2, 2, 5 },
    name_data: [5]u8 = .{ 'a', 'b', 'x', 'y', 'z' },
};

/// The schema and the struct array of `FlatInput`. The value must not move
/// after `build`.
const FlatBuilt = struct {
    id: Arrow.Schema = .{},
    name: Arrow.Schema = .{},
    root: Arrow.Schema = .{},
    top_children: [2]*Arrow.Schema = undefined,
    id_array: Arrow.Array = .{},
    name_array: Arrow.Array = .{},
    root_array: Arrow.Array = .{},
    top_children_arrays: [2]*Arrow.Array = undefined,
    buffers_id: [2]?*const anyopaque = .{ null, undefined },
    buffers_name: [3]?*const anyopaque = .{ undefined, undefined, undefined },

    fn build(built: *FlatBuilt, input: *const FlatInput) void {
        built.id = .{ .format = "l", .name = "id", .flags = 0 };
        built.buffers_id = .{ &input.id_validity, &input.id_values };
        built.id_array = .{ .length = 3, .n_buffers = 2, .buffers = &built.buffers_id };
        built.name = .{ .format = "u", .name = "name", .flags = 2 };
        built.buffers_name = .{ &input.name_validity, &input.name_offsets, &input.name_data };
        built.name_array = .{ .length = 3, .null_count = 1, .n_buffers = 3, .buffers = &built.buffers_name };
        built.root = .{ .format = "+s", .name = "", .flags = 0, .n_children = 2 };
        built.top_children = .{ &built.id, &built.name };
        built.root.children = &built.top_children;
        built.top_children_arrays = .{ &built.id_array, &built.name_array };
        built.root_array = .{ .length = 3, .n_buffers = 0, .n_children = 2 };
        built.root_array.children = &built.top_children_arrays;
    }
};

test "[unit] - [record writer]: flat records round trip to the same values" {
    var input: FlatInput = .{};
    var built: FlatBuilt = .{};
    built.build(&input);
    const expected = try dumpAll(gpa, &built.root, &built.root_array);
    defer gpa.free(expected);
    var output = try writeRows(gpa, &built.root, &.{built.root_array}, .{});
    defer output.deinit();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expectEqualSlices(usize, &.{3}, groups.items);
}

test "[unit] - [record writer]: flat records cut groups at the row and byte limits as records do" {
    var input: FlatInput = .{};
    var built: FlatBuilt = .{};
    built.build(&input);
    const expected = try dumpAll(gpa, &built.root, &built.root_array);
    defer gpa.free(expected);
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    // Rows 0 and 1 cost 32 bytes together; row 2 needs a group of its own.
    var by_bytes = try writeRows(gpa, &built.root, &.{built.root_array}, .{ .max_group_bytes = 32 });
    defer by_bytes.deinit();
    const actual = try readBack(gpa, by_bytes.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expectEqualSlices(usize, &.{ 2, 1 }, groups.items);
    // 18 bytes holds the largest row alone, so every row gets its own group.
    var single = try writeRows(gpa, &built.root, &.{built.root_array}, .{ .max_group_bytes = 18 });
    defer single.deinit();
    groups.clearRetainingCapacity();
    const single_actual = try readBack(gpa, single.written(), &groups);
    defer gpa.free(single_actual);
    try std.testing.expectEqualStrings(expected, single_actual);
    try std.testing.expectEqualSlices(usize, &.{ 1, 1, 1 }, groups.items);
    // The row limit cuts the same way.
    var by_rows = try writeRows(gpa, &built.root, &.{built.root_array}, .{ .max_group_rows = 2 });
    defer by_rows.deinit();
    groups.clearRetainingCapacity();
    const rows_actual = try readBack(gpa, by_rows.written(), &groups);
    defer gpa.free(rows_actual);
    try std.testing.expectEqualStrings(expected, rows_actual);
    try std.testing.expectEqualSlices(usize, &.{ 2, 1 }, groups.items);
}

test "[failure] - [record writer]: a flat record over the byte limit fails the writer" {
    var input: FlatInput = .{};
    var built: FlatBuilt = .{};
    built.build(&input);
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &built.root, .{ .max_group_bytes = 16 });
    defer writer.deinit();
    try std.testing.expectError(error.GroupTooLarge, writer.writeArray(&built.root_array));
    try std.testing.expectError(error.InvalidState, writer.finish());
}

test "[failure] - [record writer]: a null in a required flat field is refused" {
    var input: FlatInput = .{ .id_validity = .{0x05} };
    var built: FlatBuilt = .{};
    built.build(&input);
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &built.root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&built.root_array));
}

test "[failure] - [record writer]: a flat string that is not UTF-8 is refused" {
    var input: FlatInput = .{};
    input.name_data[3] = 0xff;
    var built: FlatBuilt = .{};
    built.build(&input);
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &built.root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&built.root_array));
}

test "[failure] - [record writer]: a struct offset and length whose sum overflows are refused" {
    const values = [_]i32{ 1, 2, 3, 4 };
    const buffers = [_]?*const anyopaque{ null, &values };
    var number: Arrow.Schema = .{ .format = "i", .name = "n", .flags = 0 };
    var children = [_]*Arrow.Schema{&number};
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var number_array: Arrow.Array = .{ .length = 4, .n_buffers = 2, .buffers = &buffers };
    var child_arrays = [_]*Arrow.Array{&number_array};
    var root_array: Arrow.Array = .{ .offset = std.math.maxInt(i64) - 1, .length = 2, .n_children = 1, .children = &child_arrays };
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));
}

test "[failure] - [record writer]: a child offset whose byte position overflows is refused" {
    const values = [_]i32{ 1, 2, 3, 4 };
    const buffers = [_]?*const anyopaque{ null, &values };
    var number: Arrow.Schema = .{ .format = "i", .name = "n", .flags = 0 };
    var children = [_]*Arrow.Schema{&number};
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    // The child's offset times the 4-byte width is past the address range.
    var number_array: Arrow.Array = .{ .offset = 1 << 62, .length = 4, .n_buffers = 2, .buffers = &buffers };
    var child_arrays = [_]*Arrow.Array{&number_array};
    var root_array: Arrow.Array = .{ .length = 1, .n_children = 1, .children = &child_arrays };
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));
}

test "[failure] - [record writer]: a nested child offset whose byte position overflows is refused" {
    const values = [_]i64{ 1, 2, 3, 4 };
    const buffers = [_]?*const anyopaque{ null, &values };
    var number: Arrow.Schema = .{ .format = "l", .name = "n", .flags = 0 };
    var inner_children = [_]*Arrow.Schema{&number};
    var inner: Arrow.Schema = .{ .format = "+s", .name = "s", .flags = 0, .n_children = 1, .children = &inner_children };
    var children = [_]*Arrow.Schema{&inner};
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    // The leaf sits under a struct, so the record is shredded row by row; its
    // offset times the 8-byte width is past the address range.
    var number_array: Arrow.Array = .{ .offset = 1 << 61, .length = 1, .n_buffers = 2, .buffers = &buffers };
    var inner_arrays = [_]*Arrow.Array{&number_array};
    var inner_array: Arrow.Array = .{ .length = 1, .n_buffers = 1, .buffers = &[_]?*const anyopaque{null}, .n_children = 1, .children = &inner_arrays };
    var child_arrays = [_]*Arrow.Array{&inner_array};
    var root_array: Arrow.Array = .{ .length = 1, .n_buffers = 1, .buffers = &[_]?*const anyopaque{null}, .n_children = 1, .children = &child_arrays };
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));
}

fn allocationFailureStream(stream: *Arrow.Stream, schema: *Arrow.Schema) callconv(.c) c_int {
    _ = stream;
    _ = schema;
    return 12;
}

fn allocationFailureBatch(stream: *Arrow.Stream, array: *Arrow.Array) callconv(.c) c_int {
    _ = stream;
    _ = array;
    return 12;
}

test "[failure] - [record writer]: a stream that reports an allocation failure is out of memory" {
    var number: Arrow.Schema = .{ .format = "i", .name = "n", .flags = 0 };
    var children = [_]*Arrow.Schema{&number};
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var stream: Arrow.Stream = .{ .get_schema = allocationFailureStream, .get_next = allocationFailureBatch };
    var sink_bytes: std.Io.Writer.Allocating = .init(gpa);
    defer sink_bytes.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink_bytes.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.OutOfMemory, writer.writeStream(&stream));
}

/// A struct array of one column with no nulls: `format` names its Arrow type and
/// `data` holds `length` values of it.
const SingleColumn = struct {
    field: Arrow.Schema = .{},
    root: Arrow.Schema = .{},
    child: [1]*Arrow.Schema = undefined,
    column: Arrow.Array = .{},
    children: [1]*Arrow.Array = undefined,
    root_array: Arrow.Array = .{},
    buffers: [2]?*const anyopaque = undefined,

    fn build(built: *SingleColumn, format: [*:0]const u8, data: *const anyopaque, length: i64) void {
        built.field = .{ .format = format, .name = "v", .flags = 0 };
        built.buffers = .{ null, data };
        built.column = .{ .length = length, .n_buffers = 2, .buffers = &built.buffers };
        built.root = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1 };
        built.child = .{&built.field};
        built.root.children = &built.child;
        built.children = .{&built.column};
        built.root_array = .{ .length = length, .n_buffers = 0, .n_children = 1 };
        built.root_array.children = &built.children;
    }
};

/// Writes the records of `built`, reads them back as Arrow, and checks the text of every row.
fn expectRoundTrip(built: *const SingleColumn) !void {
    const expected = try dumpAll(gpa, &built.root, &built.root_array);
    defer gpa.free(expected);
    var output = try writeRows(gpa, &built.root, &.{built.root_array}, .{});
    defer output.deinit();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
}

test "[unit] - [record writer]: narrow signed and unsigned integers round trip to the same values" {
    const signed = [_]i8{ -7, 0, 127 };
    var built_signed: SingleColumn = .{};
    built_signed.build("c", &signed, 3);
    try expectRoundTrip(&built_signed);

    const unsigned = [_]u16{ 0, 5, 65535 };
    var built_unsigned: SingleColumn = .{};
    built_unsigned.build("S", &unsigned, 3);
    try expectRoundTrip(&built_unsigned);
}

test "[failure] - [record writer]: a decimal128 value past its precision's width is refused" {
    // d:9,2 holds 9 digits in 4 bytes. 12345 and -12345 fit; 2^40 does not.
    const fits = [_]i128{ 12345, -12345 };
    var built_fits: SingleColumn = .{};
    built_fits.build("d:9,2", &fits, 2);
    var output = try writeRows(gpa, &built_fits.root, &.{built_fits.root_array}, .{});
    output.deinit();

    const wide = [_]i128{1 << 40};
    var built_wide: SingleColumn = .{};
    built_wide.build("d:9,2", &wide, 1);
    try std.testing.expectError(error.DecimalOutOfRange, writeRows(gpa, &built_wide.root, &.{built_wide.root_array}, .{}));
}

test "[unit] - [record writer]: millisecond and local microsecond timestamps round trip" {
    const instants = [_]i64{ 0, -86_400_000, 1_700_000_000_123 };
    for ([_][:0]const u8{ "tsm:", "tsm:UTC", "tsu:" }) |format| {
        var built: SingleColumn = .{};
        built.build(format, &instants, 3);
        try expectRoundTrip(&built);
    }
}

test "[unit] - [record writer]: large binary with 64-bit offsets round trips bytes that are not UTF-8" {
    const offsets = [_]i64{ 0, 2, 2, 5 };
    const data = [_]u8{ 0xff, 0x00, 0xc3, 0x28, 0xfe };
    const buffers = [_]?*const anyopaque{ null, &offsets, &data };
    var field: Arrow.Schema = .{ .format = "Z", .name = "blob", .flags = 0 };
    var children = [_]*Arrow.Schema{&field};
    var root: Arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var column: Arrow.Array = .{ .length = 3, .n_buffers = 3, .buffers = &buffers };
    var array_children = [_]*Arrow.Array{&column};
    const root_array: Arrow.Array = .{ .length = 3, .n_buffers = 0, .n_children = 1, .children = &array_children };
    const expected = try dumpAll(gpa, &root, &root_array);
    defer gpa.free(expected);
    var output = try writeRows(gpa, &root, &.{root_array}, .{});
    defer output.deinit();
    var groups: std.ArrayList(usize) = .empty;
    defer groups.deinit(gpa);
    const actual = try readBack(gpa, output.written(), &groups);
    defer gpa.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
}
