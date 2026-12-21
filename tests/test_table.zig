//! Tables written from Zig structs. Random rows of several struct types are written, and each cell
//! that a reader finds is compared with the field that it came from. The file must be the one that
//! a `RecordWriter` makes of the same arrays, and it must not matter whether the rows come one by
//! one, as a slice, or as slices of columns.

const std = @import("std");
const zparq = @import("zparq");
const Cell = @import("cells.zig").Cell;
const support = @import("support.zig");

const Allocating = std.Io.Writer.Allocating;
const Options = zparq.writer.RecordWriterOptions;
const RecordWriter = zparq.writer.RecordWriter;
const TableWriter = zparq.writer.TableWriter;
const gpa = std.testing.allocator;

const Colour = enum { red, green, @"light blue" };
const Sparse = enum(i16) { low = -5, high = 900 };
const Point = struct { x: f64, y: ?f32 };
const Only = enum { one };

const Numbers = struct { a: i8, b: u8, c: i16, d: u16, e: i32, f: u32, g: i64, h: u64, i: f32, j: f64, k: bool, hash: [16]u8 };
const Texts = struct { @"protein group": []const u8, binary: zparq.Binary, colour: Colour, level: Sparse, only: Only, id: u32 };
const Optionals = struct { a: ?i8, b: ?u64, c: ?f32, d: ?bool, e: ?[]const u8, f: ?zparq.Binary, g: ?Colour, h: ?[3]u8 };
const Lists = struct { ids: []const i64, scores: ?[]const ?f32, names: []const []const u8, flags: []const bool, bytes: zparq.ByteList, colours: ?[]const ?Colour, keys: []const [5]u8 };
const Structs = struct { point: Point, maybe: ?Point, points: []const Point, spots: []const ?Point };
const Deep = struct { id: u32, groups: ?[]const struct { name: ?[]const u8, items: []const struct { tags: ?[]const Colour, at: ?Point, runs: []const []const u16 } } };

const texts = [_][]const u8{ "", "K", "PEPTIDE", "héparine", "β-lactoglobuline, with a long name: β₂-Mikroglobulin", "蛋白质" };

fn random(arena: std.mem.Allocator, comptime T: type, prng: std.Random) error{OutOfMemory}!T {
    if (T == []const u8) return switch (prng.uintLessThan(u8, 4)) {
        0 => "peptide sequence of more than sixteen bytes"[0..prng.uintAtMost(usize, 43)],
        1 => try arena.dupe(u8, texts[prng.uintLessThan(usize, texts.len)]),
        else => texts[prng.uintLessThan(usize, texts.len)],
    };
    if (T == zparq.Binary) return .{ .bytes = "\xff\x00\xc3 bytes that are no text"[0..prng.uintAtMost(usize, 26)] };
    if (T == zparq.ByteList) return .{ .items = try random(arena, []const u8, prng) };
    switch (@typeInfo(T)) {
        .optional => |optional| return if (prng.uintLessThan(u8, 4) == 0) null else try random(arena, optional.child, prng),
        .bool => return prng.boolean(),
        .int => return prng.int(T),
        .float => return @bitCast(prng.int(@Int(.unsigned, @bitSizeOf(T)))),
        .@"enum" => return prng.enumValue(T),
        .array => {
            var value: T = undefined;
            for (&value) |*byte| byte.* = prng.uintLessThan(u8, 3);
            return value;
        },
        .pointer => |pointer| {
            const items = try arena.alloc(pointer.child, prng.uintAtMost(usize, 3));
            for (items) |*item| item.* = try random(arena, pointer.child, prng);
            return items;
        },
        else => {
            var value: T = undefined;
            inline for (comptime std.meta.fieldNames(T)) |name| @field(value, name) = try random(arena, @FieldType(T, name), prng);
            return value;
        },
    }
}

fn expectCell(comptime T: type, value: T, cell: Cell) !void {
    if (@typeInfo(T) == .optional) {
        try std.testing.expectEqual(value == null, cell.isNull());
        return if (value) |present| expectCell(@TypeOf(present), present, cell);
    }
    try std.testing.expect(!cell.isNull());
    if (T == zparq.Binary) {
        try std.testing.expectEqualStrings("z", cell.format());
        return std.testing.expectEqualSlices(u8, value.bytes, cell.bytes());
    }
    if (T == zparq.ByteList) return expectCell([]const i8, @ptrCast(value.items), cell);
    switch (@typeInfo(T)) {
        .bool => try std.testing.expectEqual(value, cell.boolean()),
        .int, .float, .array => try std.testing.expectEqualSlices(u8, std.mem.asBytes(&value), cell.fixed()),
        .@"enum" => try std.testing.expectEqualStrings(@tagName(value), cell.bytes()),
        .pointer => if (T == []const u8) {
            try std.testing.expectEqualStrings("u", cell.format());
            try std.testing.expectEqualStrings(value, cell.bytes());
        } else {
            const start, const end = cell.range();
            try std.testing.expectEqual(value.len, end - start);
            for (value, start..) |item, j| try expectCell(@TypeOf(item), item, cell.element(j));
        },
        else => inline for (comptime std.meta.fieldNames(T), 0..) |name, k| {
            errdefer std.debug.print("in field {s}\n", .{name});
            try std.testing.expectEqualStrings(name, std.mem.span(cell.schema.children.?[k].name.?));
            try expectCell(@FieldType(T, name), @field(value, name), cell.child(k));
        },
    }
}

fn fileOf(comptime Row: type, rows: []const Row, options: Options) ![]u8 {
    var out: Allocating = .init(gpa);
    defer out.deinit();
    var table: TableWriter(Row) = try .init(gpa, &out.writer, options);
    defer table.deinit();
    try table.appendSlice(rows);
    try table.finish();
    return out.toOwnedSlice();
}

fn expectTable(comptime Row: type, rows: []const Row, options: Options) !void {
    const file = try fileOf(Row, rows, options);
    defer gpa.free(file);
    var again: Allocating = .init(gpa);
    defer again.deinit();
    var table: TableWriter(Row) = try .init(gpa, &again.writer, options);
    defer table.deinit();
    for (rows) |row| try table.append(row);
    try table.finish();
    try std.testing.expectEqualSlices(u8, file, again.written());
    again.clearRetainingCapacity();

    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    try std.testing.expectEqual(rows.len, @as(usize, @intCast(reader.metadata.num_rows)));
    var writer: ?RecordWriter = null;
    defer if (writer) |*open| open.deinit();
    var row: usize = 0;
    for (0..reader.metadata.row_groups.len) |group| {
        var record = try zparq.readRowGroup(gpa, &reader, group);
        defer record.deinit();
        for (0..@intCast(record.array.length)) |i| {
            errdefer std.debug.print("row {d} of {s}\n", .{ row, @typeName(Row) });
            try expectCell(Row, rows[row], .of(&record.schema, &record.array, i));
            row += 1;
        }
        if (writer == null) writer = try .init(gpa, &again.writer, &record.schema, options);
        try writer.?.writeArray(&record.array);
    }
    try std.testing.expectEqual(rows.len, row);
    if (writer) |*open| {
        try open.finish();
        try std.testing.expectEqualSlices(u8, again.written(), file);
    }
}

test "[property] - [table writer]: rows of every type give their cells, and the file of a RecordWriter" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    inline for (.{ Numbers, Texts, Optionals, Lists, Structs, Deep, struct { only: Only } }) |Row| {
        for ([_]usize{ 0, 1, 9, 300, 1100, 400 }, [_]Options{ .{}, .{ .writer = .{ .page_version = .v2 } }, .{ .writer = .{ .compression = .snappy, .dictionary = .all } }, .{ .max_group_rows = 90 }, .{ .writer = .{ .dictionary = .off } }, .{ .max_group_bytes = 4000 } }) |count, options| {
            const rows = try arena.allocator().alloc(Row, count);
            for (rows) |*row| row.* = try random(arena.allocator(), Row, prng.random());
            try expectTable(Row, rows, options);
        }
    }
}

test "[unit] - [table writer]: the schema has the names, the types, and the nulls of the struct" {
    const file = try fileOf(Deep, &.{}, .{});
    defer gpa.free(file);
    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    const paths = [_][]const u8{ "id", "groups.list.element.name", "groups.list.element.items.list.element.tags.list.element", "groups.list.element.items.list.element.at.x", "groups.list.element.items.list.element.at.y", "groups.list.element.items.list.element.runs.list.element.list.element" };
    const levels = [_][2]u16{ .{ 0, 0 }, .{ 3, 1 }, .{ 5, 3 }, .{ 4, 2 }, .{ 5, 2 }, .{ 5, 4 } };
    for (paths, levels, 0..) |path, level, index| {
        const column = reader.metadata.columns[index];
        try std.testing.expectEqual(index, reader.findColumn(path).?);
        try std.testing.expectEqual(level, .{ column.max_definition_level, column.max_repetition_level });
    }
    try std.testing.expectEqual(zparq.LogicalType.string, reader.metadata.schema[reader.metadata.columns[1].node].logical_type.?);
}

test "[unit] - [table writer]: slices of columns give the file of the rows, between rows too" {
    const Row = struct { time: i64, sensor: []const u8, temperature: ?f64, tags: []const Colour };
    const count = 9000;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(3);
    var rows: std.MultiArrayList(Row) = .empty;
    defer rows.deinit(gpa);
    for (0..count) |_| try rows.append(gpa, try random(arena.allocator(), Row, prng.random()));
    const listed = try arena.allocator().alloc(Row, count);
    for (listed, 0..) |*row, i| row.* = rows.get(i);
    const expected = try fileOf(Row, listed, .{});
    defer gpa.free(expected);

    var out: Allocating = .init(gpa);
    defer out.deinit();
    var table: TableWriter(Row) = try .init(gpa, &out.writer, .{});
    defer table.deinit();
    try table.appendSlice(listed[0..5]);
    const slice = rows.slice();
    try table.appendColumns(.{ .temperature = slice.items(.temperature)[5..8990], .time = slice.items(.time)[5..8990], .tags = slice.items(.tags)[5..8990], .sensor = slice.items(.sensor)[5..8990] });
    try table.appendColumns(.{ .time = &[_]i64{}, .sensor = &[_][]const u8{}, .temperature = &[_]?f64{}, .tags = &[_][]const Colour{} });
    try table.appendSlice(listed[8990..]);
    try table.finish();
    try std.testing.expectEqualSlices(u8, expected, out.written());
}

test "[edge] - [table writer]: a row that is larger than the buffer goes by it, in its order" {
    const Row = struct { text: []const u8, n: u8 };
    const wide = try gpa.alloc(u8, 3 * 1024 * 1024);
    defer gpa.free(wide);
    @memset(wide, 'y');
    const options: Options = .{ .writer = .{ .max_page_bytes = wide.len + 64 } };
    const rows = [_]Row{ .{ .text = "a", .n = 1 }, .{ .text = wide, .n = 2 }, .{ .text = "", .n = 3 }, .{ .text = wide[0 .. 100 * 1024], .n = 4 }, .{ .text = wide[0 .. 100 * 1024], .n = 5 } };
    try expectTable(Row, &rows, options);
    var sink: std.Io.Writer.Discarding = .init(&.{});
    var table: TableWriter(Row) = try .init(gpa, &sink.writer, options);
    defer table.deinit();
    for ([_]usize{ 1, 0, 1, 2, 1 }, rows) |held, row| {
        try table.append(row);
        try std.testing.expectEqual(held, table.held.items.len);
    }
}

test "[failure] - [table writer]: columns of different lengths are refused, and leave the table open" {
    const Row = struct { a: i32, b: i32 };
    var sink: std.Io.Writer.Discarding = .init(&.{});
    var table: TableWriter(Row) = try .init(gpa, &sink.writer, .{});
    defer table.deinit();
    try std.testing.expectError(error.RowCountMismatch, table.appendColumns(.{ .a = &[_]i32{ 1, 2 }, .b = &[_]i32{1} }));
    try table.append(.{ .a = 1, .b = 2 });
    try table.setKeyValue("origin", "test");
    try table.flush();
    try table.finish();
    try std.testing.expectError(error.InvalidState, table.append(.{ .a = 1, .b = 2 }));
    try std.testing.expectError(error.InvalidState, table.appendColumns(.{ .a = &[_]i32{1}, .b = &[_]i32{1} }));
    try std.testing.expectError(error.InvalidState, table.finish());
}

test "[failure] - [table writer]: a text that is not UTF-8 is refused, wherever it stands" {
    const Name = struct { name: ?[]const u8 };
    const wrong = "caf\xe9";
    const options = [_]Options{ .{}, .{ .writer = .{ .dictionary = .off } } };
    for (options) |each| {
        try std.testing.expectError(error.InvalidBatch, fileOf(Name, &.{ .{ .name = "café" }, .{ .name = wrong } }, each));
        try std.testing.expectError(error.InvalidBatch, fileOf(struct { names: []const []const u8 }, &.{.{ .names = &.{ "a", wrong } }}, each));
        const file = try fileOf(struct { name: zparq.Binary }, &.{.{ .name = .{ .bytes = wrong } }}, each);
        gpa.free(file);
    }
}

fn writeDeep(allocator: std.mem.Allocator, rows: []const Deep) !void {
    var sink: std.Io.Writer.Discarding = .init(&.{});
    var table: TableWriter(Deep) = try .init(allocator, &sink.writer, .{});
    defer table.deinit();
    for (rows) |row| table.append(row) catch |err| {
        try std.testing.expectError(error.InvalidState, table.append(row));
        try std.testing.expectError(error.InvalidState, table.finish());
        return err;
    };
    try table.finish();
}

test "[failure] - [table writer]: a table survives every allocation failure, and takes no row after one" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(5);
    var rows: [6]Deep = undefined;
    for (&rows) |*row| row.* = try random(arena.allocator(), Deep, prng.random());
    try std.testing.checkAllAllocationFailures(gpa, writeDeep, .{@as([]const Deep, &rows)});
}

fn Wide(comptime count: usize) type {
    @setEvalBranchQuota(100_000);
    const kinds = [_]type{ i64, ?f64, []const u8, ?[]const ?f32, ?Point, Colour };
    var names: [count][]const u8 = undefined;
    var types: [count]type = undefined;
    for (&names, &types, 0..) |*name, *T, i| {
        name.* = std.fmt.comptimePrint("column {d}", .{i});
        T.* = kinds[i % kinds.len];
    }
    return @Struct(.auto, null, &names, &types, &@splat(.{}));
}

test "[edge] - [table writer]: a struct of 150 fields compiles, and gives its table" {
    @setEvalBranchQuota(100_000);
    const Row = Wide(150);
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(11);
    var rows: [40]Row = undefined;
    for (&rows) |*row| row.* = try random(arena.allocator(), Row, prng.random());
    try expectTable(Row, &rows, .{});
}
