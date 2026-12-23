//! Arrow rows written as row groups by `RecordWriter`: from arrays over plain memory, from the
//! stream of a reader, and from streams that fail.
//!
//! Tests of the byte limit count what a row costs: its values, 4 bytes for the length of a text,
//! and 3 for a value that may be null. Nested rows are taken apart in blocks. The file depends
//! neither on the size of a block nor on how the rows are spread over the arrays that bring them.

const std = @import("std");
const zparq = @import("zparq");
const cells = @import("cells.zig");
const support = @import("support.zig");
const Maker = @import("random_arrays.zig").Maker;

const Arrow = zparq.arrow;
const Options = zparq.writer.RecordWriterOptions;
const RecordWriter = zparq.writer.RecordWriter;
const Typed = support.Typed;
const gpa = std.testing.allocator;
const nullable = Typed.nullable;

fn nestedTable(arena: std.mem.Allocator) !*Typed {
    const id: *Typed = try .make(arena, "l", "id", 4, &.{ null, &[_]i64{ 1, 2, 3, 4 } }, .{});
    const tag: *Typed = try .texts(arena, "u", "element", &.{ "a", null, "b" });
    const tags: *Typed = try .make(arena, "+l", "tags", 4, &.{ &[_]u8{0b1110}, &[_]i32{ 0, 0, 0, 2, 3 } }, .{ .flags = nullable, .nulls = 1, .children = &.{tag} });
    const key: *Typed = try .make(arena, "u", "key", 3, &.{ null, &[_]i32{ 0, 1, 2, 3 }, "xyz" }, .{});
    const value: *Typed = try .make(arena, "l", "value", 3, &.{ &[_]u8{0b101}, &[_]i64{ 1, 0, 3 } }, .{ .flags = nullable, .nulls = 1 });
    const entries: *Typed = try .make(arena, "+s", "entries", 3, &.{null}, .{ .children = &.{ key, value } });
    const pairs: *Typed = try .make(arena, "+m", "pairs", 4, &.{ &[_]u8{0b1101}, &[_]i32{ 0, 1, 1, 1, 3 } }, .{ .flags = nullable, .nulls = 1, .children = &.{entries} });
    const x: *Typed = try .make(arena, "g", "x", 4, &.{ &[_]u8{0b1011}, &[_]f64{ 1.5, 0, 0, 4.5 } }, .{ .flags = nullable, .nulls = 1 });
    const y: *Typed = try .make(arena, "g", "y", 4, &.{ null, &[_]f64{ 2.5, 0, 3.5, 5.5 } }, .{});
    const point: *Typed = try .make(arena, "+s", "point", 4, &.{&[_]u8{0b1101}}, .{ .flags = nullable, .nulls = 1, .children = &.{ x, y } });
    return .table(arena, 4, &.{ id, tags, pairs, point });
}

fn flatTable(arena: std.mem.Allocator) !*Typed {
    const id: *Typed = try .make(arena, "l", "id", 3, &.{ &[_]u8{0b111}, &[_]i64{ 10, 20, 30 } }, .{});
    const name: *Typed = try .texts(arena, "u", "name", &.{ "ab", null, "xyz" });
    return .table(arena, 3, &.{ id, name });
}

fn write(schema: *const Arrow.Schema, arrays: []const *const Arrow.Array, options: Options) !std.Io.Writer.Allocating {
    return writeInBlocks(schema, arrays, options, 1024);
}

fn writeInBlocks(schema: *const Arrow.Schema, arrays: []const *const Arrow.Array, options: Options, block_rows: usize) !std.Io.Writer.Allocating {
    var output: std.Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    var writer: RecordWriter = try .init(gpa, &output.writer, schema, options);
    defer writer.deinit();
    writer.shredder.block_rows = block_rows;
    for (arrays) |array| try writer.writeArray(array);
    try writer.finish();
    return output;
}

fn expectFile(bytes: []const u8, table: *const Typed, groups: []const i64) !void {
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    try std.testing.expectEqual(groups.len, reader.metadata.row_groups.len);
    var row: usize = 0;
    for (groups, 0..) |rows, group| {
        var read = try zparq.readRowGroup(gpa, &reader, group);
        defer read.deinit();
        try std.testing.expectEqual(rows, read.array.length);
        try std.testing.expect(cells.countsNulls(&read.schema, &read.array));
        try std.testing.expectEqual(null, cells.difference(.of(&table.schema, &table.array, row), .of(&read.schema, &read.array, 0), @intCast(rows), null));
        row += @intCast(rows);
    }
    try std.testing.expectEqual(table.array.length, @as(i64, @intCast(row)));
}

fn expectRoundTrip(table: *const Typed, options: Options, groups: []const i64) !void {
    var output = try write(&table.schema, &.{&table.array}, options);
    defer output.deinit();
    try expectFile(output.written(), table, groups);
}

fn expectRefused(expected: anyerror, table: *const Typed, options: Options) !void {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer: RecordWriter = try .init(gpa, &output.writer, &table.schema, options);
    defer writer.deinit();
    try std.testing.expectError(expected, writer.writeArray(&table.array));
    try std.testing.expectError(error.InvalidState, writer.finish());
}

fn expectSchemaRefused(expected: anyerror, table: *const Typed, options: Options) !void {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try std.testing.expectError(expected, RecordWriter.init(gpa, &output.writer, &table.schema, options));
    try std.testing.expectEqual(0, output.written().len);
}

test "[unit] - [record writer]: nested and flat rows round trip to the same values" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    try expectRoundTrip(try nestedTable(arena.allocator()), .{}, &.{4});
    const flat = try flatTable(arena.allocator());
    try expectRoundTrip(flat, .{}, &.{3});
    flat.array.n_buffers = 0;
    flat.array.buffers = null;
    try expectRoundTrip(flat, .{}, &.{3});
}

test "[regression] - [record writer]: the parts of a map have the names that Parquet gives them" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try nestedTable(arena.allocator());
    for (table.schema.children.?[2].children.?[0].children.?[0..2], [_][*:0]const u8{ "keys", "values" }) |part, name| part.name = name;
    var output = try write(&table.schema, &.{&table.array}, .{});
    defer output.deinit();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expect(reader.findColumn("pairs.key_value.key") != null);
    try std.testing.expect(reader.findColumn("pairs.key_value.value") != null);
}

test "[unit] - [record writer]: slices of one struct array keep their rows and cut groups at records" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try nestedTable(arena.allocator());
    var slices: [3]Arrow.Array = @splat(table.array);
    for (&slices, [_]i64{ 0, 1, 3 }, [_]i64{ 1, 2, 1 }) |*slice, offset, length| {
        slice.offset = offset;
        slice.length = length;
    }
    var output = try write(&table.schema, &.{ &slices[0], &slices[1], &slices[2] }, .{ .max_group_rows = 3 });
    defer output.deinit();
    try expectFile(output.written(), table, &.{ 3, 1 });
}

test "[unit] - [record writer]: flush ends a row group at the records written so far" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try nestedTable(arena.allocator());
    var halves: [2]Arrow.Array = @splat(table.array);
    halves[1].offset = 2;
    for (&halves) |*half| half.length = 2;
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer: RecordWriter = try .init(gpa, &output.writer, &table.schema, .{});
    defer writer.deinit();
    try writer.writeArray(&halves[0]);
    try writer.flush();
    try writer.flush();
    try writer.writeArray(&halves[1]);
    try writer.finish();
    try std.testing.expectError(error.InvalidState, writer.flush());
    try expectFile(output.written(), table, &.{ 2, 2 });
}

test "[unit] - [record writer]: the byte limit cuts groups between records" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    try expectRoundTrip(try nestedTable(arena.allocator()), .{ .max_group_bytes = 128 }, &.{ 2, 1, 1 });
    const flat = try flatTable(arena.allocator());
    const row_costs = [_]usize{ 8 + 3 + 4 + "ab".len, 8 + 3 + 4, 8 + 3 + 4 + "xyz".len };
    try expectRoundTrip(flat, .{ .max_group_bytes = row_costs[0] + row_costs[1] }, &.{ 2, 1 });
    try expectRoundTrip(flat, .{ .max_group_bytes = row_costs[2] }, &.{ 1, 1, 1 });
    try expectRoundTrip(flat, .{ .max_group_rows = 2 }, &.{ 2, 1 });
}

test "[edge] - [record writer]: a record larger than the group limit has a group of its own" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    try expectRoundTrip(try nestedTable(arena.allocator()), .{ .max_group_bytes = 8 }, &.{ 1, 1, 1, 1 });
    try expectRoundTrip(try flatTable(arena.allocator()), .{ .max_group_bytes = 16 }, &.{ 1, 1, 1 });
}

test "[failure] - [record writer]: a group limit of zero is refused before the magic is written" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try nestedTable(arena.allocator());
    for ([_]Options{ .{ .max_group_rows = 0 }, .{ .max_group_bytes = 0 }, .{ .max_group_rows = std.math.maxInt(usize) } }) |options| try expectSchemaRefused(error.InvalidOptions, table, options);
}

test "[failure] - [record writer]: a null in a required field is refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const required: *Typed = try .make(a, "l", "id", 3, &.{ &[_]u8{0b101}, &[_]i64{ 1, 2, 3 } }, .{ .nulls = 1 });
    try expectRefused(error.InvalidArray, try .table(a, 3, &.{required}), .{});
    const inner: *Typed = try .make(a, "+s", "point", 3, &.{&[_]u8{0b111}}, .{ .flags = nullable, .children = &.{required} });
    try expectRefused(error.InvalidArray, try .table(a, 3, &.{inner}), .{});
}

test "[failure] - [record writer]: a text that is not UTF-8 is refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][*:0]const u8{ "u", "U", "vu" }) |format| {
        const text: *Typed = try .texts(a, format, "text", &.{ "ab", null, "x\xffz" });
        try expectRefused(error.InvalidArray, try .table(a, 3, &.{text}), .{});
    }
}

test "[failure] - [record writer]: a view that names bytes past its data buffer is refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const text: *Typed = try .texts(a, "vu", "text", &.{"0123456789abcdefgh"});
    const view: *cells.View = @ptrCast(@alignCast(@constCast(text.array.buffers.?[1].?)));
    const table: *Typed = try .table(a, 1, &.{text});
    try expectRoundTrip(table, .{}, &.{1});
    view.offset = 4;
    try expectRefused(error.InvalidArray, table, .{});
}

test "[failure] - [record writer]: an offset whose sum or byte position overflows is refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const values = [_]i64{ 1, 2, 3, 4 };
    const table: *Typed = try .table(a, 2, &.{try .make(a, "i", "n", 4, &.{ null, &values }, .{})});
    table.array.offset = std.math.maxInt(i64) - 1;
    try expectRefused(error.InvalidArray, table, .{});
    const far: *Typed = try .make(a, "i", "n", 4, &.{ null, &values }, .{ .offset = 1 << 62 });
    try expectRefused(error.InvalidArray, try .table(a, 1, &.{far}), .{});
    const inner: *Typed = try .make(a, "+s", "s", 1, &.{null}, .{ .children = &.{try .make(a, "l", "n", 1, &.{ null, &values }, .{ .offset = 1 << 61 })} });
    try expectRefused(error.InvalidArray, try .table(a, 1, &.{inner}), .{});
}

test "[unit] - [record writer]: texts, bytes, and lists with 64-bit offsets round trip" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const words: *Typed = try .make(a, "U", "words", 3, &.{ null, &[_]i64{ 0, 2, 2, 4 }, "ab\xc3\xa9" }, .{});
    const blobs: *Typed = try .make(a, "Z", "blobs", 3, &.{ null, &[_]i64{ 0, 2, 2, 5 }, "\xff\x00\xc3\x28\xfe" }, .{});
    const item: *Typed = try .make(a, "i", "item", 3, &.{ null, &[_]i32{ 1, 2, 3 } }, .{});
    const items: *Typed = try .make(a, "+L", "items", 3, &.{ null, &[_]i64{ 0, 2, 2, 3 } }, .{ .children = &.{item} });
    try expectRoundTrip(try .table(a, 3, &.{ words, blobs, items }), .{}, &.{3});
}

test "[unit] - [record writer]: string and binary views round trip to the same values" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const text: *Typed = try .viewsOfTwoBuffers(a, "vu", "text");
    try expectRoundTrip(try .table(a, 4, &.{ text, try .viewsOfTwoBuffers(a, "vz", "blob") }), .{}, &.{4});
    const plain: *Typed = try .texts(a, "u", "text", &Typed.in_two_buffers);
    try std.testing.expectEqual(null, cells.difference(.of(&plain.schema, &plain.array, 0), .of(&text.schema, &text.array, 0), 4, null));
}

test "[unit] - [record writer]: small integers and timestamps round trip to the same values" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const signed: *Typed = try .make(a, "c", "signed", 3, &.{ null, &[_]i8{ -7, 0, 127 } }, .{});
    const unsigned: *Typed = try .make(a, "S", "unsigned", 3, &.{ null, &[_]u16{ 0, 5, 65535 } }, .{});
    var columns: [5]*Typed = .{ signed, unsigned, undefined, undefined, undefined };
    const instants = [_]i64{ 0, -86_400_000, 1_700_000_000_123 };
    for (columns[2..], [_][*:0]const u8{ "tsm:", "tsm:UTC", "tsu:" }, [_][*:0]const u8{ "a", "b", "c" }) |*column, format, name| column.* = try .make(a, format, name, 3, &.{ null, &instants }, .{});
    try expectRoundTrip(try .table(a, 3, &columns), .{}, &.{3});
}

test "[failure] - [record writer]: a decimal128 value past its precision's width is refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    try expectRoundTrip(try .table(a, 2, &.{try .make(a, "d:9,2", "v", 2, &.{ null, &[_]i128{ 12345, -12345 } }, .{})}), .{}, &.{2});
    try expectRefused(error.DecimalOutOfRange, try .table(a, 1, &.{try .make(a, "d:9,2", "v", 1, &.{ null, &[_]i128{1 << 40} }, .{})}), .{});
}

test "[failure] - [record writer]: types that Parquet has not, and dictionaries, are refused by name" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][*:0]const u8{ "n", "tss:", "tdm", "tts", "d:38,10,256", "+w:4", "+u", "c:", "tDs", "tDn", "tiM", "tiD", "tin", "+r", "+vl", "+vL" }) |format| {
        try expectSchemaRefused(error.UnsupportedType, try .table(a, 0, &.{try .make(a, format, "value", 0, &.{}, .{ .flags = nullable })}), .{});
    }
    const codes: *Typed = try .make(a, "i", "code", 0, &.{}, .{ .flags = nullable });
    codes.schema.dictionary = &(try Typed.texts(a, "u", "values", &.{})).schema;
    try expectSchemaRefused(error.UnsupportedType, try .table(a, 0, &.{codes}), .{});
}

fn extension(comptime name: []const u8) []const u8 {
    const key = "ARROW:extension:name";
    return std.mem.toBytes(@as(i32, 1)) ++ std.mem.toBytes(@as(i32, key.len)) ++ key ++ std.mem.toBytes(@as(i32, name.len)) ++ name;
}

test "[unit] - [record writer]: JSON, ENUM, and BSON extensions round trip with their annotations" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const doc: *Typed = try .texts(a, "u", "doc", &.{ "{}", "[]" });
    const kind: *Typed = try .texts(a, "u", "kind", &.{ "red", "" });
    const blob: *Typed = try .texts(a, "z", "blob", &.{ "\xff\x00", "\x7f" });
    doc.schema.metadata = comptime extension("arrow.json").ptr;
    kind.schema.metadata = comptime extension("parquet.enum").ptr;
    blob.schema.metadata = comptime extension("parquet.bson").ptr;
    const table: *Typed = try .table(a, 2, &.{ doc, kind, blob });
    var output = try write(&table.schema, &.{&table.array}, .{});
    defer output.deinit();
    try expectFile(output.written(), table, &.{2});
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    for (reader.metadata.schema[1..], [_]zparq.ConvertedType{ .json, .@"enum", .bson }) |node, converted| try std.testing.expectEqual(converted, node.converted_type);

    blob.schema.metadata = comptime extension("arrow.json").ptr;
    try expectSchemaRefused(error.InvalidSchema, table, .{});
}

fn writeOnce(allocator: std.mem.Allocator, schema: *const Arrow.Schema, arrays: []const *const Arrow.Array, options: Options) !void {
    var buffer: [256]u8 = undefined;
    var sink: std.Io.Writer.Discarding = .init(&buffer);
    var writer: RecordWriter = try .init(allocator, &sink.writer, schema, options);
    defer writer.deinit();
    for (arrays) |array| try writer.writeArray(array);
    try writer.finish();
}

test "[failure] - [record writer]: an allocation failure at any point of two groups leaves no leak" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try nestedTable(arena.allocator());
    try std.testing.checkAllAllocationFailures(gpa, writeOnce, .{ &table.schema, @as([]const *const Arrow.Array, &.{&table.array}), Options{ .max_group_rows = 2 } });

    var prng = std.Random.DefaultPrng.init(7);
    const options: Options = .{ .max_group_rows = 50, .writer = .{ .compression = .snappy, .dictionary = .all, .max_page_rows = 8, .max_dictionary_page_bytes = 24 } };
    for ([_]usize{ 0, 2 }) |depth| {
        const maker: Maker = .{ .arena = arena.allocator(), .random = prng.random(), .longest_list = 2, .repeats = true };
        var arrays: [2]*Arrow.Array = undefined;
        const schema = try maker.table(depth, &arrays, 40);
        try std.testing.checkAllAllocationFailures(gpa, writeOnce, .{ &schema, @as([]const *const Arrow.Array, &arrays), options });
    }
}

// --- Streams ---

fn streamOf(reader: *const zparq.Reader) !Arrow.Stream {
    return Arrow.exportRecordStream(try zparq.RecordBatchReader.init(gpa, reader, .{}));
}

fn schemaOf(stream: *Arrow.Stream) !Arrow.Schema {
    var schema: Arrow.Schema = .{};
    try std.testing.expectEqual(0, stream.get_schema.?(stream, &schema));
    return schema;
}

fn rewrite(bytes: []const u8, options: Options) !std.Io.Writer.Allocating {
    var source = try zparq.openBuffer(gpa, bytes, .{});
    defer source.deinit();
    var stream = try streamOf(&source);
    defer stream.release.?(&stream);
    var schema = try schemaOf(&stream);
    defer schema.release.?(&schema);
    var output: std.Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    var writer: RecordWriter = try .init(gpa, &output.writer, &schema, options);
    defer writer.deinit();
    try writer.writeStream(&stream);
    try writer.finish();
    return output;
}

fn expectRewritten(bytes: []const u8) !void {
    var output = try rewrite(bytes, .{});
    defer output.deinit();
    var source = try zparq.openBuffer(gpa, bytes, .{});
    defer source.deinit();
    var whole = try zparq.readRowGroup(gpa, &source, 0);
    defer whole.deinit();
    try expectFile(output.written(), &.{ .schema = whole.schema, .array = whole.array }, &.{whole.array.length});
}

test "[unit] - [record writer]: a reader's Arrow stream round trips through writeStream" {
    for ([_][]const u8{ support.fixtures.nested, support.fixtures.case_types, support.fixtures.struct_list }) |bytes| try expectRewritten(bytes);
}

fn writeText(cell: cells.Cell, out: *std.Io.Writer) !void {
    if (cell.isNull()) return out.writeByte('~');
    switch (cells.kindOf(cell.schema)) {
        .structure => {
            for (0..@intCast(cell.array.n_children)) |k| {
                try out.writeAll(if (k == 0) "{" else ", ");
                try writeText(cell.child(k), out);
            }
            try out.writeByte('}');
        },
        .list => {
            const start, const end = cell.range();
            try out.writeByte('[');
            for (start..end) |j| {
                if (j > start) try out.writeAll(", ");
                try writeText(cell.element(j), out);
            }
            try out.writeByte(']');
        },
        .bytes => try out.print("\"{s}\"", .{cell.bytes()}),
        .boolean => try out.print("{}", .{cell.boolean()}),
        .fixed => if (cell.integer()) |value| try out.print("{d}", .{value}) else try out.print("0x{x}", .{cell.fixed()}),
    }
}

test "[unit] - [record batch reader]: nested BOOLEAN, small integers, bytes, maps of lists, and integer decimals read as they are" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.case_types, .{});
    defer reader.deinit();
    var whole = try zparq.readRowGroup(gpa, &reader, 0);
    defer whole.deinit();
    var text: std.Io.Writer.Allocating = .init(gpa);
    defer text.deinit();
    for (0..@intCast(whole.array.length)) |row| {
        try writeText(.of(&whole.schema, &whole.array, row), &text.writer);
        try text.writer.writeByte('\n');
    }
    try std.testing.expectEqualStrings(
        \\{{true, -128, 65535, 0x616263}, [true, ~, false], [{"a", [1, 2]}, {"b", ~}], -123456789, -123456789012345678}
        \\{~, ~, ~, ~, ~}
        \\{{~, 127, ~, ~}, [], [], 1, 1}
        \\{{false, ~, 0, 0x78797a}, [false], [{"c", [~, 3]}, {"d", []}], 999999999, 999999999999999999}
        \\
    , text.written());
}

fn expectLeafPathBytes(bytes: []const u8, options: Options) !void {
    var direct = try rewrite(bytes, options);
    defer direct.deinit();
    var written = try zparq.openBuffer(gpa, direct.written(), .{});
    defer written.deinit();
    var by_leaf: std.Io.Writer.Allocating = .init(gpa);
    defer by_leaf.deinit();
    var writer: zparq.writer.Writer = try .initSchema(gpa, &by_leaf.writer, written.metadata.schema, options.writer);
    defer writer.deinit();
    for (written.metadata.row_groups, 0..) |group, index| {
        try writer.beginRowGroup(@intCast(group.num_rows));
        for (written.metadata.columns, 0..) |column, leaf| {
            var batch = try written.readColumn(gpa, index, leaf, .{});
            defer batch.deinit(gpa);
            const flat = column.max_definition_level <= 1 and column.max_repetition_level == 0;
            if (flat) try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = batch.len }) else try writer.appendLeaf(&batch);
            try writer.endColumn();
        }
    }
    try writer.finish();
    try std.testing.expectEqualSlices(u8, by_leaf.written(), direct.written());
}

test "[unit] - [record writer]: nested leaves write the bytes of the leaf path under every option" {
    for ([_][]const u8{ support.fixtures.nested, support.fixtures.nested_strings, support.fixtures.struct_list }) |bytes| for ([_]Options{
        .{},
        .{ .max_group_rows = 2 },
        .{ .writer = .{ .page_version = .v2 } },
        .{ .writer = .{ .dictionary = .off } },
        .{ .writer = .{ .dictionary = .all } },
        .{ .writer = .{ .dictionary = .all, .max_dictionary_page_bytes = 8, .max_page_rows = 2 } },
        .{ .writer = .{ .dictionary = .off, .encodings = .{ .integer = .delta_binary_packed, .byte_array = .delta_length_byte_array, .float = .byte_stream_split } } },
        .{ .writer = .{ .dictionary = .off, .encodings = .{ .integer = .byte_stream_split, .byte_array = .delta_byte_array } } },
        .{ .writer = .{ .compression = .snappy } },
        .{ .writer = .{ .compression = .zstd, .page_version = .v2 } },
        .{ .writer = .{ .checksums = false, .statistics = false, .page_index = false } },
        .{ .writer = .{ .max_page_rows = 1, .dictionary = .byte_arrays } },
        .{ .writer = .{ .dictionary = .off, .max_page_bytes = 48 } },
    }) |options| try expectLeafPathBytes(bytes, options);
}

test "[failure] - [record writer]: a stream of another shape is refused" {
    var other = try zparq.openBuffer(gpa, support.fixtures.nested_strings, .{});
    defer other.deinit();
    var stream = try streamOf(&other);
    defer stream.release.?(&stream);
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer: RecordWriter = try .init(gpa, &output.writer, &(try nestedTable(arena.allocator())).schema, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidSchema, writer.writeStream(&stream));
}

fn schemaWithoutMemory(_: *Arrow.Stream, _: *Arrow.Schema) callconv(.c) c_int {
    return support.enumToInt(std.posix.E.NOMEM);
}

fn arrayWithoutMemory(_: *Arrow.Stream, _: *Arrow.Array) callconv(.c) c_int {
    return support.enumToInt(std.posix.E.NOMEM);
}

test "[failure] - [record writer]: a stream that reports an allocation failure is out of memory" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var stream: Arrow.Stream = .{ .get_schema = schemaWithoutMemory, .get_next = arrayWithoutMemory };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer: RecordWriter = try .init(gpa, &output.writer, &(try flatTable(arena.allocator())).schema, .{});
    defer writer.deinit();
    try std.testing.expectError(error.OutOfMemory, writer.writeStream(&stream));
}

// --- Blocks and pages ---

test "[property] - [record blocks]: blocks of rows write the file that single rows write, and broken arrays fail in both" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var refused: usize = 0;
    for (0..16) |round| {
        var arena: std.heap.ArenaAllocator = .init(gpa);
        defer arena.deinit();
        const maker: Maker = .{ .arena = arena.allocator(), .random = random, .longest_list = if (round % 8 == 0) 40 else 3, .breaks = round % 4 == 3 };
        var arrays: [2]*Arrow.Array = undefined;
        const schema = try maker.table(3, &arrays, if (round % 8 == 0) 30 else 120);
        const options: Options = .{
            .max_group_rows = if (random.boolean()) 1 << 20 else random.intRangeAtMost(usize, 1, 90),
            .max_group_bytes = if (random.boolean()) 1 << 26 else random.intRangeAtMost(usize, 2000, 9000),
        };
        var expected = writeInBlocks(&schema, &arrays, options, 1) catch {
            refused += 1;
            if (write(&schema, &arrays, options)) |_| return error.TestUnexpectedResult else |_| continue;
        };
        defer expected.deinit();
        var actual = try writeInBlocks(&schema, &arrays, options, if (random.boolean()) 1024 else random.intRangeAtMost(usize, 2, 50));
        defer actual.deinit();
        try std.testing.expectEqualSlices(u8, expected.written(), actual.written());
    }
    try std.testing.expect(refused <= 4);
}

fn randomOptions(random: std.Random) Options {
    return .{
        .max_group_rows = if (random.boolean()) 1 << 20 else random.intRangeAtMost(usize, 1, 300),
        .writer = .{
            .compression = ([_]zparq.Codec{ .snappy, .snappy, .zstd, .lz4_raw, .uncompressed })[random.uintLessThan(usize, 5)],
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
        var arena: std.heap.ArenaAllocator = .init(gpa);
        defer arena.deinit();
        const maker: Maker = .{ .arena = arena.allocator(), .random = random, .repeats = round % 4 < 2 };
        var whole: [1]*Arrow.Array = undefined;
        const schema = try maker.table(if (round % 2 == 0) 0 else 2, &whole, 400);
        var parts: std.ArrayList(*Arrow.Array) = .empty;
        var row: i64 = 0;
        while (row < whole[0].length) {
            const part = try maker.arena.create(Arrow.Array);
            part.* = whole[0].*;
            part.offset += row;
            part.length = @min(whole[0].length - row, 1 + random.uintLessThan(u8, if (random.boolean()) 3 else 150));
            part.null_count = -1;
            try parts.append(maker.arena, part);
            row += part.length;
        }
        const options = randomOptions(random);
        var expected = try write(&schema, &whole, options);
        defer expected.deinit();
        var actual = try write(&schema, parts.items, options);
        defer actual.deinit();
        try std.testing.expectEqualSlices(u8, expected.written(), actual.written());
    }
}

fn twoNumbers(arena: std.mem.Allocator, values: []const i64) !*Typed {
    var columns: [2]*Typed = undefined;
    for (&columns, [_][*:0]const u8{ "x", "y" }) |*column, name| column.* = try .make(arena, "l", name, values.len, &.{ null, values.ptr }, .{});
    return .table(arena, values.len, &columns);
}

test "[unit] - [record pages]: pages are compressed as their rows arrive, and those of the first column written" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var values: [400]i64 = undefined;
    for (&values, 0..) |*value, i| value.* = @intCast(i * 7919);
    const table = try twoNumbers(arena.allocator(), &values);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer: RecordWriter = try .init(gpa, &output.writer, &table.schema, .{ .writer = .{ .compression = .snappy, .dictionary = .all, .max_dictionary_page_bytes = 32, .max_page_rows = 50 } });
    defer writer.deinit();
    try writer.writeArray(&table.array);
    const first = output.written().len - "PAR1".len;
    try std.testing.expect(first > 0);
    var waiting = writer.groups.chunks[1].waiting_dictionary.?.len;
    for (writer.groups.chunks[1].waiting.items) |span| waiting += span.len;
    try std.testing.expectEqual(first, waiting);
    for (writer.groups.chunks) |*chunk| try std.testing.expectEqual(0, chunk.page.entries);
    try writer.finish();
    try std.testing.expectEqual(0, writer.groups.writer.output.store.len);
}

test "[unit] - [record pages]: the buffers and dictionaries of a row group are freed when it ends, and its pages' memory stays" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const values = try arena.allocator().alloc(i64, 40_000);
    var prng = std.Random.DefaultPrng.init(3);
    prng.random().bytes(std.mem.sliceAsBytes(values));
    const table = try twoNumbers(arena.allocator(), values);
    var buffer: [256]u8 = undefined;
    var sink: std.Io.Writer.Discarding = .init(&buffer);
    var writer: RecordWriter = try .init(gpa, &sink.writer, &table.schema, .{ .writer = .{ .dictionary = .all, .columns = &.{.{ .path = "y", .dictionary = false }} } });
    defer writer.deinit();
    const store = &writer.groups.writer.output.store;
    var blocks: ?usize = null;
    for (0..3) |_| {
        try writer.writeArray(&table.array);
        try std.testing.expect(writer.groups.chunks[0].dictionary.count > 0);
        try writer.flush();
        try std.testing.expect(store.blocks.items.len > 1);
        try std.testing.expectEqual(blocks orelse store.blocks.items.len, store.blocks.items.len);
        blocks = store.blocks.items.len;
        try std.testing.expectEqual(0, store.len);
        for (writer.groups.chunks) |*chunk| {
            try std.testing.expectEqual(0, chunk.dictionary.plain.capacity + chunk.dictionary.table.len);
            try std.testing.expectEqual(0, chunk.page.plain.list.capacity);
        }
    }
    try writer.finish();
}

test "[edge] - [record blocks]: rows with long lists are shredded in smaller blocks" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const rows = 300;
    const offsets = try a.alloc(i32, rows + 1);
    for (offsets, 0..) |*offset, i| offset.* = @intCast(i * 1000);
    const values = try a.alloc(i32, rows * 1000);
    for (values, 0..) |*value, i| value.* = @intCast(i % 977);
    const element: *Typed = try .make(a, "i", "element", values.len, &.{ null, values.ptr }, .{});
    const table: *Typed = try .table(a, rows, &.{try .make(a, "+l", "list", rows, &.{ null, offsets.ptr }, .{ .children = &.{element} })});
    var expected = try writeInBlocks(&table.schema, &.{&table.array}, .{}, 1);
    defer expected.deinit();
    var actual = try write(&table.schema, &.{&table.array}, .{});
    defer actual.deinit();
    try std.testing.expectEqualSlices(u8, expected.written(), actual.written());
}

test "[edge] - [record blocks]: one row with more entries than a block holds keeps all its lists" {
    const block_entries = 65_536;
    const lists = 1_000;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const list_bits = try a.alloc(u8, lists / 8 + 1);
    @memset(list_bits, 0);
    const ends = try a.alloc(i32, lists + 1);
    ends[0] = 0;
    for (0..lists) |i| {
        const there = i % 11 != 0;
        list_bits[i / 8] |= @as(u8, @intFromBool(there)) << @intCast(i % 8);
        ends[i + 1] = ends[i] + if (there) @as(i32, @intCast(50 * (i % 4))) else 0;
    }
    const values = try a.alloc(i32, @intCast(ends[lists]));
    try std.testing.expect(values.len > block_entries);
    const value_bits = try a.alloc(u8, values.len / 8 + 1);
    @memset(value_bits, 0);
    for (values, 0..) |*value, i| {
        value.* = @intCast(i);
        value_bits[i / 8] |= @as(u8, @intFromBool(i % 7 != 0)) << @intCast(i % 8);
    }
    const number: *Typed = try .make(a, "i", "element", values.len, &.{ value_bits.ptr, values.ptr }, .{ .flags = nullable, .nulls = -1 });
    const inner: *Typed = try .make(a, "+l", "element", lists, &.{ list_bits.ptr, ends.ptr }, .{ .flags = nullable, .nulls = -1, .children = &.{number} });
    const outer: *Typed = try .make(a, "+l", "lists", 1, &.{ null, &[_]i32{ 0, lists } }, .{ .children = &.{inner} });
    try expectRoundTrip(try .table(a, 1, &.{outer}), .{ .writer = .{ .max_page_rows = 1 << 20 } }, &.{1});
}
