//! `RecordWriter` shreds rows in blocks, and one by one where a block does not do. Both write
//! the same file and refuse the same input, for any nested Arrow data. So do pages that are
//! encoded as their rows arrive, and pages of rows that wait for the end of their group.

const std = @import("std");
const zparq = @import("zparq");
const Arrow = zparq.arrow;
const gpa = std.testing.allocator;

/// Random Arrow data of a random schema, all in one arena.
const Maker = struct {
    arena: std.mem.Allocator,
    random: std.Random,
    /// Longest list, and whether to break one array.
    longest: usize,
    breaks: bool,
    /// Whether values repeat, so that a dictionary stays small.
    repeats: bool = false,

    const Field = struct { schema: *Arrow.Schema, array: *Arrow.Array };
    const Leaf = enum { boolean, int8, uint16, int32, int64, bytes3, decimal, string, large_string, view };

    fn copy(maker: Maker, value: anytype) !*@TypeOf(value) {
        const place = try maker.arena.create(@TypeOf(value));
        place.* = value;
        return place;
    }

    /// The schema of a field, at most `depth` levels deep.
    fn schema(maker: Maker, name: [*:0]const u8, depth: usize) !*Arrow.Schema {
        const random = maker.random;
        const flags: i64 = if (random.boolean()) 2 else 0;
        if (depth == 0 or random.uintLessThan(u8, 5) < 2) return maker.copy(Arrow.Schema{ .name = name, .flags = flags, .format = switch (random.enumValue(Leaf)) {
            .boolean => "b",
            .int8 => "c",
            .uint16 => "S",
            .int32 => "i",
            .int64 => "l",
            .bytes3 => "w:3",
            .decimal => "d:20,2",
            .string => "u",
            .large_string => "U",
            .view => "vu",
        } });
        const kind = random.uintLessThan(u8, 4);
        const children = try maker.arena.alloc(*Arrow.Schema, if (kind == 0) random.intRangeAtMost(usize, 1, 3) else 1);
        if (kind == 3) {
            const parts = try maker.arena.alloc(*Arrow.Schema, 2);
            for (parts, [_][*:0]const u8{ "key", "value" }) |*part, part_name| part.* = try maker.schema(part_name, depth - 1);
            parts[0].flags = 0;
            children[0] = try maker.copy(Arrow.Schema{ .format = "+s", .name = "entries", .n_children = 2, .children = parts.ptr });
        } else for (children, 0..) |*child, i| child.* = try maker.schema(([_][*:0]const u8{ "a", "b", "c" })[i], depth - 1);
        return maker.copy(Arrow.Schema{ .name = name, .flags = flags, .format = ([_][*:0]const u8{ "+s", "+l", "+L", "+m" })[kind], .n_children = @intCast(children.len), .children = children.ptr });
    }

    /// Values of `form` for `length` places after an offset of a few.
    fn array(maker: Maker, form: *const Arrow.Schema, length: usize) !*Arrow.Array {
        const random = maker.random;
        const arena = maker.arena;
        const offset = if (random.boolean()) random.uintAtMost(usize, 9) else 0;
        const count = offset + length;
        const format = std.mem.span(form.format.?);
        const nullable = form.flags & 2 != 0;
        // Broken data: a null where none may be, text that is not UTF-8, or offsets that go back.
        const broken = maker.breaks and random.uintLessThan(u8, 6) == 0;
        var validity: ?*const anyopaque = null;
        var nulls: i64 = 0;
        if ((nullable or broken) and random.uintLessThan(u8, 3) != 0) {
            const bitmap = try arena.alloc(u8, count / 8 + 1);
            const density = random.uintAtMost(u8, 9);
            for (bitmap) |*byte| {
                byte.* = 0;
                for (0..8) |bit| byte.* |= @as(u8, @intFromBool(random.uintLessThan(u8, 10) >= density)) << @intCast(bit);
            }
            for (offset..count) |i| nulls += @intFromBool(bitmap[i / 8] >> @intCast(i % 8) & 1 == 0);
            validity = bitmap.ptr;
        }
        var buffers: std.ArrayList(?*const anyopaque) = .empty;
        try buffers.append(arena, validity);
        var children: []*Arrow.Array = &.{};
        const lists = std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+m") or std.mem.eql(u8, format, "+L");
        const text = std.mem.eql(u8, format, "u") or std.mem.eql(u8, format, "U");
        if (std.mem.eql(u8, format, "+s")) {
            children = try arena.alloc(*Arrow.Array, @intCast(form.n_children));
            for (children, form.children.?) |*child, child_form| child.* = try maker.array(child_form, count);
        } else if (lists or text) {
            const wide = format[format.len - 1] == 'L' or format[0] == 'U';
            const width: usize = if (wide) 8 else 4;
            const offsets = try arena.alloc(u8, (count + 1) * width);
            var end: usize = random.uintAtMost(usize, 5);
            for (0..count + 1) |i| {
                if (i > 0) end += if (random.uintLessThan(u8, 4) == 0) 0 else random.uintAtMost(usize, if (text) 14 else maker.longest);
                const written = if (broken and random.uintLessThan(usize, count + 1) == 0) end / 2 else end;
                if (wide) std.mem.writeInt(i64, offsets[i * 8 ..][0..8], @intCast(written), .little) else std.mem.writeInt(i32, offsets[i * 4 ..][0..4], @intCast(written), .little);
            }
            try buffers.append(arena, offsets.ptr);
            if (text) {
                const bytes = try arena.alloc(u8, end + 1);
                for (bytes) |*byte| byte.* = if (maker.repeats) 'a' else random.intRangeAtMost(u8, ' ', '~');
                if (broken) bytes[random.uintLessThan(usize, bytes.len)] = 0xff;
                try buffers.append(arena, bytes.ptr);
            } else {
                children = try arena.alloc(*Arrow.Array, 1);
                children[0] = try maker.array(form.children.?[0], end);
            }
        } else if (std.mem.eql(u8, format, "vu")) {
            const views = try arena.alloc(u8, count * 16);
            const long = "a value that is longer than a view holds by itself";
            for (0..count) |i| {
                const view = views[i * 16 ..][0..16];
                @memset(view, 0);
                const size = random.uintAtMost(usize, 20);
                std.mem.writeInt(i32, view[0..4], @intCast(size), .little);
                if (size <= 12) @memcpy(view[4..][0..size], long[0..size]) else @memcpy(view[4..8], long[0..4]);
            }
            const sizes = try arena.dupe(i64, &.{long.len});
            try buffers.appendSlice(arena, &.{ views.ptr, long.ptr, sizes.ptr });
        } else {
            const width: usize = switch (format[0]) {
                'b', 'c' => 1,
                'S' => 2,
                'i' => 4,
                'l' => 8,
                'w' => 3,
                else => 16,
            };
            const values = try arena.alignedAlloc(u8, .@"16", count * width + 1);
            random.bytes(values);
            if (width == 16) for (0..count) |i| std.mem.writeInt(i128, values[i * 16 ..][0..16], random.int(i64), .little);
            if (maker.repeats) for (values, 0..) |*byte, i| {
                byte.* &= if (i % width == 0) 3 else 0;
            };
            try buffers.append(arena, values.ptr);
        }
        return maker.copy(Arrow.Array{ .length = @intCast(length), .offset = @intCast(offset), .null_count = nulls, .n_buffers = @intCast(buffers.items.len), .buffers = buffers.items.ptr, .n_children = @intCast(children.len), .children = if (children.len > 0) children.ptr else null });
    }
};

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

/// What was encoded before the row group of its rows ended: the chunks that had pages, and the
/// bytes in the sink, summed up after each array.
const Ahead = struct { chunks: usize = 0, bytes: u64 = 0 };

/// `write` with the pages encoded each time that `window` logical bytes of rows wait. Adds what
/// was ahead to `ahead`.
fn writeAhead(allocator: std.mem.Allocator, output: *std.Io.Writer, schema: *const Arrow.Schema, arrays: []const *Arrow.Array, options: zparq.writer.RecordWriterOptions, window: usize, ahead: *Ahead) !void {
    var writer = try zparq.writer.RecordWriter.init(allocator, output, schema, options);
    defer writer.deinit();
    writer.window_bytes = window;
    for (arrays) |array| {
        try writer.writeArray(array);
        for (writer.chunks) |chunk| ahead.chunks += @intFromBool(chunk.ahead);
        if (writer.writer.groups.items.len == 0) ahead.bytes += writer.writer.position - 4;
    }
    try writer.finish();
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
        const fields = try maker.arena.alloc(*Arrow.Schema, random.intRangeAtMost(usize, 1, 3));
        for (fields, 0..) |*field, i| field.* = try maker.schema(([_][*:0]const u8{ "x", "y", "z" })[i], 3);
        const schema: Arrow.Schema = .{ .format = "+s", .name = "", .n_children = @intCast(fields.len), .children = fields.ptr };
        var arrays: [2]*Arrow.Array = undefined;
        for (&arrays) |*array| {
            const rows = random.uintAtMost(usize, if (round % 8 == 0) 30 else 120);
            const children = try maker.arena.alloc(*Arrow.Array, fields.len);
            for (children, fields) |*child, field| child.* = try maker.array(field, rows);
            array.* = try maker.copy(Arrow.Array{ .length = @intCast(rows), .n_buffers = 1, .buffers = &.{null}, .n_children = @intCast(children.len), .children = children.ptr });
        }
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

/// Random arrays of a random schema: flat rows in every second round.
fn randomArrays(maker: Maker, round: usize, arrays: []*Arrow.Array, most_rows: usize) !Arrow.Schema {
    const random = maker.random;
    const fields = try maker.arena.alloc(*Arrow.Schema, random.intRangeAtMost(usize, 1, 3));
    for (fields, 0..) |*field, i| field.* = try maker.schema(([_][*:0]const u8{ "x", "y", "z" })[i], if (round % 2 == 0) 0 else 2);
    for (arrays) |*array| {
        const rows = random.uintAtMost(usize, most_rows);
        const children = try maker.arena.alloc(*Arrow.Array, fields.len);
        for (children, fields) |*child, field| child.* = try maker.array(field, rows);
        array.* = try maker.copy(Arrow.Array{ .length = @intCast(rows), .n_buffers = 1, .buffers = &.{null}, .n_children = @intCast(children.len), .children = children.ptr });
    }
    return .{ .format = "+s", .name = "", .n_children = @intCast(fields.len), .children = fields.ptr };
}

test "[property] - [record pages]: pages encoded as their rows arrive make the file that waiting rows make" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var ahead: Ahead = .{};
    for (0..40) |round| {
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const maker: Maker = .{ .arena = arena.allocator(), .random = random, .longest = 3, .breaks = false, .repeats = round % 4 < 2 };
        var arrays: [3]*Arrow.Array = undefined;
        const schema = try randomArrays(maker, round, &arrays, 150);
        const options: zparq.writer.RecordWriterOptions = .{
            .max_group_rows = if (random.boolean()) 1 << 20 else random.intRangeAtMost(usize, 1, 300),
            .writer = .{
                .compression = ([_]zparq.metadata.Codec{ .snappy, .snappy, .zstd, .lz4_raw, .uncompressed })[random.uintLessThan(usize, 5)],
                .coalesce_pages = random.uintLessThan(u8, 8) == 0,
                .page_version = random.enumValue(zparq.writer.PageVersion),
                .dictionary = random.enumValue(zparq.writer.DictionaryPolicy),
                .max_dictionary_page_bytes = random.intRangeAtMost(usize, 8, 400),
                .encodings = .{ .integer = random.enumValue(zparq.writer.IntegerEncoding), .byte_array = random.enumValue(zparq.writer.ByteArrayEncoding) },
                .max_page_rows = random.intRangeAtMost(usize, 1, 60),
                .max_page_bytes = random.intRangeAtMost(usize, 80, 900),
                .page_index = random.boolean(),
                .statistics = random.boolean(),
            },
        };
        var expected: std.Io.Writer.Allocating = .init(gpa);
        defer expected.deinit();
        try writeAhead(gpa, &expected.writer, &schema, &arrays, options, std.math.maxInt(usize), &ahead);
        const waited = ahead;
        var actual: std.Io.Writer.Allocating = .init(gpa);
        defer actual.deinit();
        try writeAhead(gpa, &actual.writer, &schema, &arrays, options, random.intRangeAtMost(usize, 1, 4000), &ahead);
        try std.testing.expectEqualSlices(u8, expected.written(), actual.written());
        if (round == 0) try std.testing.expectEqual(Ahead{}, waited);
    }
    // Most rounds had pages before the end of a group, and some wrote those of the first column.
    try std.testing.expect(ahead.chunks > 40 and ahead.bytes > 0);
}

test "[unit] - [record pages]: the first column is written while rows arrive, and the next one waits" {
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

    // The dictionary has room for four values, so it ends with the first page of a column.
    const options: zparq.writer.RecordWriterOptions = .{ .writer = .{ .compression = .snappy, .dictionary = .all, .max_dictionary_page_bytes = 32, .max_page_rows = 50 } };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.RecordWriter.init(gpa, &output.writer, &schema, options);
    defer writer.deinit();
    writer.window_bytes = 1600;
    try writer.writeArray(&array);
    // Two such columns have pages of the same size.
    const waiting = writer.chunks[1].ahead_pages.items.len;
    try std.testing.expectEqual(@as(usize, 0), writer.chunks[0].ahead_pages.items.len);
    try std.testing.expect(waiting > 0 and output.written().len >= 4 + waiting);
    try writer.finish();

    var expected: std.Io.Writer.Allocating = .init(gpa);
    defer expected.deinit();
    var ahead: Ahead = .{};
    try writeAhead(gpa, &expected.writer, &schema, &.{&array}, options, std.math.maxInt(usize), &ahead);
    try std.testing.expectEqualSlices(u8, expected.written(), output.written());
}

test "[failure] - [record pages]: an allocation failure while pages are encoded ahead leaves no leak" {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var prng = std.Random.DefaultPrng.init(7);
    for (0..2) |round| {
        const maker: Maker = .{ .arena = arena.allocator(), .random = prng.random(), .longest = 2, .breaks = false, .repeats = true };
        var arrays: [2]*Arrow.Array = undefined;
        const schema = try randomArrays(maker, round, &arrays, 40);
        var ahead: Ahead = .{};
        try std.testing.checkAllAllocationFailures(gpa, discardAhead, .{ &schema, @as([]const *Arrow.Array, &arrays), &ahead });
        try std.testing.expect(ahead.chunks > 0);
    }
}

fn discardAhead(allocator: std.mem.Allocator, schema: *const Arrow.Schema, arrays: []const *Arrow.Array, ahead: *Ahead) !void {
    var buffer: [256]u8 = undefined;
    var sink: std.Io.Writer.Discarding = .init(&buffer);
    try writeAhead(allocator, &sink.writer, schema, arrays, .{ .writer = .{ .compression = .snappy, .dictionary = .all, .max_page_rows = 8, .max_dictionary_page_bytes = 24 } }, 200, ahead);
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
