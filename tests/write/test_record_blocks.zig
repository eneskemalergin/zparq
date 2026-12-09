//! `RecordWriter` shreds rows in blocks, and one by one where a block does not do. Both write
//! the same file and refuse the same input, for any nested Arrow data. Nor does the file
//! depend on how the rows are spread over the arrays that bring them.

const std = @import("std");
const zparq = @import("zparq");
const Arrow = zparq.arrow;
const Maker = @import("../random_arrays.zig").Maker;
const gpa = std.testing.allocator;

/// The file of `arrays`, or the error that writing them gives.
fn write(schema: *const Arrow.Schema, arrays: []const *Arrow.Array, options: zparq.writer.RecordWriterOptions, by_block: bool) !std.Io.Writer.Allocating {
    var output: std.Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &output.writer, schema, options);
    defer writer.deinit();
    writer.by_block = by_block;
    for (arrays) |array| try writer.writeArray(array);
    try writer.finish();
    return output;
}

test "[property] - [record blocks]: blocks of rows write the file that single rows write, or fail as they do" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var refused: usize = 0;
    for (0..24) |round| {
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const maker: Maker = .{ .arena = arena.allocator(), .random = random, .longest = if (round % 8 == 0) 40 else 3, .breaks = round % 4 == 3 };
        var arrays: [2]*Arrow.Array = undefined;
        const schema = try maker.table(3, &arrays, if (round % 8 == 0) 30 else 120);
        const options: zparq.writer.RecordWriterOptions = .{
            .max_group_rows = if (random.boolean()) 1 << 20 else random.intRangeAtMost(usize, 1, 90),
            .max_group_bytes = if (random.boolean()) 1 << 26 else random.intRangeAtMost(usize, 2000, 9000),
        };
        var expected = write(&schema, &arrays, options, false) catch |err| {
            refused += 1;
            try std.testing.expectError(err, write(&schema, &arrays, options, true));
            continue;
        };
        defer expected.deinit();
        var actual = try write(&schema, &arrays, options, true);
        defer actual.deinit();
        try std.testing.expectEqualSlices(u8, expected.written(), actual.written());
    }
    // Neither all nor none of the broken input is refused.
    try std.testing.expect(refused < 24);
}

/// Random options that cut many pages and end many dictionaries.
fn randomOptions(random: std.Random) zparq.writer.RecordWriterOptions {
    return .{
        .max_group_rows = if (random.boolean()) 1 << 20 else random.intRangeAtMost(usize, 1, 300),
        .writer = .{
            .compression = ([_]zparq.metadata.Codec{ .snappy, .snappy, .zstd, .lz4_raw, .uncompressed })[random.uintLessThan(usize, 5)],
            .page_version = random.enumValue(zparq.writer.PageVersion),
            .dictionary = random.enumValue(zparq.writer.DictionaryPolicy),
            .max_dictionary_page_bytes = random.intRangeAtMost(usize, 8, 400),
            .encodings = .{ .integer = random.enumValue(zparq.writer.IntegerEncoding), .byte_array = random.enumValue(zparq.writer.ByteArrayEncoding), .boolean = random.enumValue(zparq.writer.BooleanEncoding) },
            .max_page_rows = random.intRangeAtMost(usize, 1, 60),
            .max_page_bytes = random.intRangeAtMost(usize, 80, 900),
            .page_index = random.boolean(),
            .statistics = random.boolean(),
        },
    };
}

test "[property] - [record pages]: the file does not depend on how its rows are spread over arrays" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for (0..40) |round| {
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const maker: Maker = .{ .arena = arena.allocator(), .random = random, .longest = 3, .breaks = false, .repeats = round % 4 < 2 };
        var whole: [1]*Arrow.Array = undefined;
        // Flat rows in every second round.
        const schema = try maker.table(if (round % 2 == 0) 0 else 2, &whole, 400);
        var parts: std.ArrayList(*Arrow.Array) = .empty;
        const rows: usize = @intCast(whole[0].length);
        var row: usize = 0;
        while (row < rows) {
            const count = @min(rows - row, 1 + random.uintLessThan(usize, if (random.boolean()) 3 else 150));
            const part = try maker.arena.create(Arrow.Array);
            part.* = whole[0].*;
            part.offset += @intCast(row);
            part.length = @intCast(count);
            part.null_count = -1;
            try parts.append(maker.arena, part);
            row += count;
        }
        const options = randomOptions(random);
        var expected = try write(&schema, &whole, options, true);
        defer expected.deinit();
        var actual = try write(&schema, parts.items, options, true);
        defer actual.deinit();
        try std.testing.expectEqualSlices(u8, expected.written(), actual.written());
    }
}

test "[unit] - [record pages]: pages are compressed as their rows arrive, and those of the first column written" {
    var values: [400]i64 = undefined;
    for (&values, 0..) |*value, i| value.* = @intCast(i * 7919);
    var x: Arrow.Schema = .{ .format = "l", .name = "x" };
    var y: Arrow.Schema = .{ .format = "l", .name = "y" };
    var fields = [_]*Arrow.Schema{ &x, &y };
    const schema: Arrow.Schema = .{ .format = "+s", .name = "", .n_children = 2, .children = &fields };
    var buffers = [_]?*const anyopaque{ null, &values };
    var column: Arrow.Array = .{ .length = values.len, .n_buffers = 2, .buffers = &buffers };
    var columns = [_]*Arrow.Array{ &column, &column };
    var array: Arrow.Array = .{ .length = values.len, .n_buffers = 1, .buffers = &.{null}, .n_children = 2, .children = &columns };

    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    // The dictionary has room for four values, so it ends with the first page of a column.
    var writer = try zparq.writer.RecordWriter.init(gpa, &output.writer, &schema, .{ .writer = .{ .compression = .snappy, .dictionary = .all, .max_dictionary_page_bytes = 32, .max_page_rows = 50 } });
    defer writer.deinit();
    try writer.writeArray(&array);
    // The two columns have the same pages. Those of the second wait for the end of the first.
    const first = output.written().len - 4;
    try std.testing.expect(first > 0);
    var waiting = writer.group.chunks[1].waiting_dictionary.?.len;
    for (writer.group.chunks[1].waiting.items) |span| waiting += span.len;
    try std.testing.expectEqual(first, waiting);
    for (writer.group.chunks) |*chunk| try std.testing.expectEqual(@as(usize, 0), chunk.page.entries);
    try writer.finish();
    try std.testing.expectEqual(@as(usize, 0), writer.writer.output.store.len);
}

test "[unit] - [record pages]: the buffers and dictionaries of a row group are freed when it ends, and its pages' memory stays" {
    const values = try gpa.alloc(i64, 40_000);
    defer gpa.free(values);
    var prng = std.Random.DefaultPrng.init(3);
    prng.random().bytes(std.mem.sliceAsBytes(values));
    var x: Arrow.Schema = .{ .format = "l", .name = "x" };
    var y: Arrow.Schema = .{ .format = "l", .name = "y" };
    var fields = [_]*Arrow.Schema{ &x, &y };
    const schema: Arrow.Schema = .{ .format = "+s", .name = "", .n_children = 2, .children = &fields };
    var buffers = [_]?*const anyopaque{ null, values.ptr };
    var column: Arrow.Array = .{ .length = @intCast(values.len), .n_buffers = 2, .buffers = &buffers };
    var columns = [_]*Arrow.Array{ &column, &column };
    var array: Arrow.Array = .{ .length = @intCast(values.len), .n_buffers = 1, .buffers = &.{null}, .n_children = 2, .children = &columns };

    var buffer: [256]u8 = undefined;
    var sink: std.Io.Writer.Discarding = .init(&buffer);
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink.writer, &schema, .{ .writer = .{ .dictionary = .all, .columns = &.{.{ .path = "y", .dictionary = false }} } });
    defer writer.deinit();
    const store = &writer.writer.output.store;
    var blocks: ?usize = null;
    for (0..3) |_| {
        try writer.writeArray(&array);
        try std.testing.expect(writer.group.chunks[0].dictionary.len() > 0);
        try writer.flush();
        // Each group has the same pages, so none needs more blocks than the first.
        try std.testing.expect(store.blocks.items.len > 1);
        try std.testing.expectEqual(blocks orelse store.blocks.items.len, store.blocks.items.len);
        blocks = store.blocks.items.len;
        try std.testing.expectEqual(@as(usize, 0), store.len);
        for (writer.group.chunks) |*chunk| {
            try std.testing.expectEqual(@as(usize, 0), chunk.dictionary.plain.capacity + chunk.dictionary.table.len);
            try std.testing.expectEqual(@as(usize, 0), chunk.page.plain.list.capacity);
        }
    }
    try writer.finish();
}

test "[failure] - [record pages]: an allocation failure at any point of two groups leaves no leak" {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var prng = std.Random.DefaultPrng.init(7);
    for (0..2) |round| {
        const maker: Maker = .{ .arena = arena.allocator(), .random = prng.random(), .longest = 2, .breaks = false, .repeats = true };
        var arrays: [2]*Arrow.Array = undefined;
        const schema = try maker.table(if (round == 0) 0 else 2, &arrays, 40);
        try std.testing.checkAllAllocationFailures(gpa, discard, .{ &schema, @as([]const *Arrow.Array, &arrays) });
    }
}

fn discard(allocator: std.mem.Allocator, schema: *const Arrow.Schema, arrays: []const *Arrow.Array) !void {
    var buffer: [256]u8 = undefined;
    var sink: std.Io.Writer.Discarding = .init(&buffer);
    var writer = try zparq.writer.RecordWriter.init(allocator, &sink.writer, schema, .{ .max_group_rows = 50, .writer = .{ .compression = .snappy, .dictionary = .all, .max_page_rows = 8, .max_dictionary_page_bytes = 24 } });
    defer writer.deinit();
    for (arrays) |array| try writer.writeArray(array);
    try writer.finish();
}

test "[edge] - [record blocks]: rows with long lists are shredded in smaller blocks" {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const rows = 300;
    const elements = rows * 1000;
    const offsets = try arena.allocator().alloc(i32, rows + 1);
    for (offsets, 0..) |*offset, i| offset.* = @intCast(i * 1000);
    const values = try arena.allocator().alloc(i32, elements);
    for (values, 0..) |*value, i| value.* = @intCast(i % 977);
    var item: Arrow.Schema = .{ .format = "i", .name = "element" };
    var items = [_]*Arrow.Schema{&item};
    var list: Arrow.Schema = .{ .format = "+l", .name = "list", .n_children = 1, .children = &items };
    var fields = [_]*Arrow.Schema{&list};
    const schema: Arrow.Schema = .{ .format = "+s", .name = "", .n_children = 1, .children = &fields };
    var value_buffers = [_]?*const anyopaque{ null, values.ptr };
    var value_array: Arrow.Array = .{ .length = elements, .n_buffers = 2, .buffers = &value_buffers };
    var value_arrays = [_]*Arrow.Array{&value_array};
    var list_buffers = [_]?*const anyopaque{ null, offsets.ptr };
    var list_array: Arrow.Array = .{ .length = rows, .n_buffers = 2, .buffers = &list_buffers, .n_children = 1, .children = &value_arrays };
    var columns = [_]*Arrow.Array{&list_array};
    var array: Arrow.Array = .{ .length = rows, .n_buffers = 1, .buffers = &.{null}, .n_children = 1, .children = &columns };
    var expected = try write(&schema, &.{&array}, .{}, false);
    defer expected.deinit();
    var actual = try write(&schema, &.{&array}, .{}, true);
    defer actual.deinit();
    try std.testing.expectEqualSlices(u8, expected.written(), actual.written());
}
