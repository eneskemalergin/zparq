//! Tables of Zig structs, written and read back. Random rows of several struct types are written,
//! and each cell that a reader finds is compared with the field that it came from. The file must
//! be the one that a `RecordWriter` makes of the same arrays, and it must not matter whether the
//! rows come one by one, as a slice, or as slices of columns.
//!
//! A `TableReader` must give the same rows back in every form. What a struct and a file may differ
//! in, and the error for each way in which they may not, have a table of their own.

const std = @import("std");
const zparq = @import("zparq");
const Cell = @import("cells.zig").Cell;
const support = @import("support.zig");

const Allocating = std.Io.Writer.Allocating;
const Options = zparq.writer.RecordWriterOptions;
const RecordWriter = zparq.writer.RecordWriter;
const TableReader = zparq.TableReader;
const TableWriter = zparq.writer.TableWriter;
const gpa = std.testing.allocator;

const Colour = enum { red, green, @"light blue" };
const Sparse = enum(i16) { low = -5, high = 900 };
const Point = struct { x: f64, y: ?f32 };
const Only = enum { one };

const Numbers = struct { a: i8, b: u8, c: i16, d: u16, e: i32, f: u32, g: i64, h: u64, i: f32, j: f64, k: bool, hash: [16]u8 };
const Texts = struct { @"protein group": []const u8, binary: zparq.types.Binary, colour: Colour, level: Sparse, only: Only, id: u32 };
const Optionals = struct { a: ?i8, b: ?u64, c: ?f32, d: ?bool, e: ?[]const u8, f: ?zparq.types.Binary, g: ?Colour, h: ?[3]u8 };
const Lists = struct { ids: []const i64, scores: ?[]const ?f32, names: []const []const u8, flags: []const bool, bytes: zparq.types.ByteList, colours: ?[]const ?Colour, keys: []const [5]u8 };
const Structs = struct { point: Point, maybe: ?Point, points: []const Point, spots: []const ?Point };
const Deep = struct { id: u32, groups: ?[]const struct { name: ?[]const u8, items: []const struct { tags: ?[]const Colour, at: ?Point, runs: []const []const u16 } } };

const texts = [_][]const u8{ "", "K", "PEPTIDE", "héparine", "β-lactoglobuline, with a long name: β₂-Mikroglobulin", "蛋白质" };

fn random(arena: std.mem.Allocator, comptime T: type, prng: std.Random) error{OutOfMemory}!T {
    if (T == []const u8) return switch (prng.uintLessThan(u8, 4)) {
        0 => "peptide sequence of more than sixteen bytes"[0..prng.uintAtMost(usize, 43)],
        1 => try arena.dupe(u8, texts[prng.uintLessThan(usize, texts.len)]),
        else => texts[prng.uintLessThan(usize, texts.len)],
    };
    if (T == zparq.types.Binary) return .{ .bytes = "\xff\x00\xc3 bytes that are no text"[0..prng.uintAtMost(usize, 26)] };
    if (T == zparq.types.ByteList) return .{ .items = try random(arena, []const u8, prng) };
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
    if (T == zparq.types.Binary) {
        try std.testing.expectEqualStrings("z", cell.format());
        return std.testing.expectEqualSlices(u8, value.bytes, cell.bytes());
    }
    if (T == zparq.types.ByteList) return expectCell([]const i8, @ptrCast(value.items), cell);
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

fn expectRow(comptime T: type, expected: T, actual: T) !void {
    switch (@typeInfo(T)) {
        .optional => {
            try std.testing.expectEqual(expected == null, actual == null);
            if (expected) |present| try expectRow(@TypeOf(present), present, actual.?);
        },
        .bool, .int, .float, .array => try std.testing.expectEqualSlices(u8, std.mem.asBytes(&expected), std.mem.asBytes(&actual)),
        .@"enum" => try std.testing.expectEqual(expected, actual),
        .pointer => if (T == []const u8) try std.testing.expectEqualStrings(expected, actual) else {
            try std.testing.expectEqual(expected.len, actual.len);
            for (expected, actual) |one, other| try expectRow(@TypeOf(one), one, other);
        },
        else => inline for (comptime std.meta.fieldNames(T)) |name| {
            errdefer std.debug.print("in field {s}\n", .{name});
            try expectRow(@FieldType(T, name), @field(expected, name), @field(actual, name));
        },
    }
}

fn expectRead(comptime Row: type, rows: []const Row, reader: *const zparq.Reader, max_rows: usize) !void {
    var table: TableReader(Row) = try .init(gpa, reader, .{ .max_rows = max_rows });
    defer table.deinit();
    var at: usize = 0;
    while (try table.next()) |block| : (at += block.len) {
        for (rows[at..][0..block.len], block) |expected, actual| try expectRow(Row, expected, actual);
    }
    try std.testing.expectEqual(rows.len, at);
    table.rewind();
    at = 0;
    while (try table.nextColumns()) |columns| {
        inline for (comptime std.meta.fieldNames(Row)) |name| {
            const values = @field(columns, name);
            for (rows[at..][0..values.len], values) |expected, actual| try expectRow(@FieldType(Row, name), @field(expected, name), actual);
        }
        at += @field(columns, std.meta.fieldNames(Row)[0]).len;
    }
    try std.testing.expectEqual(rows.len, at);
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
    try expectRead(Row, rows, &reader, 50);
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

fn expectTables(comptime rows_of: []const type) !void {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    inline for (rows_of) |Row| {
        for ([_]Options{
            .{},
            .{},
            .{ .writer = .{ .compression = .snappy, .dictionary = .all }, .max_group_rows = 50 },
            .{ .writer = .{ .compression = .uncompressed, .dictionary = .off, .page_version = .v2 }, .max_group_bytes = 4000 },
        }, [_]usize{ 0, 1, 130, 60 }) |options, count| {
            const rows = try arena.allocator().alloc(Row, count);
            for (rows) |*row| row.* = try random(arena.allocator(), Row, prng.random());
            try expectTable(Row, rows, options);
        }
    }
}

test "[property] - [table writer]: rows of flat columns give their cells, and the file of a RecordWriter" {
    try expectTables(&.{ Numbers, Texts, Optionals, struct { only: Only } });
}

test "[property] - [table writer]: rows with lists give their cells, and the file of a RecordWriter" {
    try expectTables(&.{Lists});
}

test "[property] - [table writer]: rows with structs, and lists of them, give their cells, and the file of a RecordWriter" {
    try expectTables(&.{ Structs, Deep });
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

    out.clearRetainingCapacity();
    var one: TableWriter(Row) = try .init(gpa, &out.writer, .{});
    defer one.deinit();
    for (listed) |row| try one.append(row);
    try one.finish();
    try std.testing.expectEqualSlices(u8, expected, out.written());
}

test "[edge] - [table writer]: a slice of long texts is written in blocks of fewer rows" {
    const Row = struct { n: u32, text: []const u8 };
    const long = try gpa.alloc(u8, 9000);
    defer gpa.free(long);
    @memset(long, 'x');
    var rows: [200]Row = undefined;
    for (&rows, 0..) |*row, i| row.* = .{ .n = @intCast(i), .text = long[0 .. long.len - i] };
    try expectTable(Row, &rows, .{ .max_group_rows = 150 });
}

test "[edge] - [table writer]: a row that is larger than the buffer goes by it, in its order, on a page of its own" {
    const Row = struct { text: []const u8, n: u8 };
    const wide = try gpa.alloc(u8, 1536 * 1024);
    defer gpa.free(wide);
    @memset(wide, 'y');
    const rows = [_]Row{ .{ .text = "a", .n = 1 }, .{ .text = wide, .n = 2 }, .{ .text = "", .n = 3 }, .{ .text = wide[0 .. 100 * 1024], .n = 4 }, .{ .text = wide[0 .. 100 * 1024], .n = 5 } };
    try expectTable(Row, &rows, .{});
    var sink: std.Io.Writer.Discarding = .init(&.{});
    var table: TableWriter(Row) = try .init(gpa, &sink.writer, .{});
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
        const file = try fileOf(struct { name: zparq.types.Binary }, &.{.{ .name = .{ .bytes = wrong } }}, each);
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

// --- Reading ---

const Stored = struct {
    a: i8 = -3,
    b: u32 = 4_000_000_000,
    c: f32 = 1.5,
    text: []const u8 = "red",
    maybe: ?i64 = null,
    point: Point = .{ .x = 2, .y = null },
    list: []const ?i16 = &.{ 7, null },
    names: []const []const u8 = &.{ "green", "blue" },
    key: [4]u8 = "four".*,
};

fn read(comptime Row: type, file: []const u8, options: zparq.TableReaderOptions, arena: std.mem.Allocator) ![]Row {
    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    var table: TableReader(Row) = try .init(gpa, &reader, options);
    defer table.deinit();
    return table.readAll(arena);
}

test "[unit] - [table reader]: a struct names some columns, in any order, in wider types, and with defaults" {
    const Row = struct {
        text: Colour,
        c: f64,
        b: i64,
        a: ?i32,
        maybe: ?i64,
        point: ?struct { y: ?f64, z: f32 = 9, x: f64 },
        list: []const ?i32,
        names: ?[]const zparq.types.Binary,
        missing: ?[]const u8 = null,
        count: u16 = 12,
        empty: struct { p: bool = true, q: ?f32 = null } = .{},
    };
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const file = try fileOf(Stored, &.{ .{}, .{ .a = 5, .text = "light blue", .maybe = 8, .list = &.{} } }, .{});
    defer gpa.free(file);
    const rows = try read(Row, file, .{}, arena.allocator());
    const first: Row = .{ .text = .red, .c = 1.5, .b = 4_000_000_000, .a = -3, .maybe = null, .point = .{ .y = null, .x = 2 }, .list = &.{ 7, null }, .names = &.{ .{ .bytes = "green" }, .{ .bytes = "blue" } } };
    try std.testing.expectEqual(2, rows.len);
    try expectRow(Row, first, rows[0]);
    var second = first;
    second.a = 5;
    second.text = .@"light blue";
    second.maybe = 8;
    second.list = &.{};
    try expectRow(Row, second, rows[1]);

    const none = try read(struct { missing: i32 = 4, point: struct { z: ?bool = false } }, file, .{}, arena.allocator());
    try std.testing.expectEqual(2, none.len);
    for (none) |row| try std.testing.expectEqual(.{ 4, false }, .{ row.missing, row.point.z });
    try std.testing.expectEqual(2, (try read(struct { missing: i32 = 4 }, file, .{}, arena.allocator())).len);
}

test "[property] - [table reader]: many rows keep their lists and numbers, in wider types too" {
    const Row = struct { id: u32, ratio: f32, ids: []const i32, names: []const []const u8, points: ?[]const Point };
    const Wider = struct { id: i64, ratio: f64, ids: []const i64, points: []const struct { x: f64, y: ?f64 } = &.{} };
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const rows = try arena.allocator().alloc(Row, 700);
    const wider = try arena.allocator().alloc(Wider, rows.len);
    for (rows, wider, 0..) |*row, *wide, i| {
        row.* = try random(arena.allocator(), Row, prng.random());
        row.id = @intCast(i);
        row.ratio = @floatFromInt(i);
        row.points = row.points orelse &.{};
        const ids = try arena.allocator().alloc(i64, row.ids.len);
        for (ids, row.ids) |*id, narrow| id.* = narrow;
        const points = try arena.allocator().alloc(std.meta.Elem(@FieldType(Wider, "points")), row.points.?.len);
        for (points, row.points.?) |*point, narrow| point.* = .{ .x = narrow.x, .y = if (narrow.y) |y| y else null };
        wide.* = .{ .id = row.id, .ratio = row.ratio, .ids = ids, .points = points };
    }
    const file = try fileOf(Row, rows, .{});
    defer gpa.free(file);
    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    try expectRead(Row, rows, &reader, 65_536);
    try expectRead(Wider, wider, &reader, 65_536);
}

test "[edge] - [table reader]: readAll keeps rows that need more room than it takes at first" {
    const Row = struct { key: [4096]u8, id: u32 };
    const rows = try gpa.alloc(Row, 300);
    defer gpa.free(rows);
    for (rows, 0..) |*row, i| row.* = .{ .key = @splat(@intCast(i % 7)), .id = @intCast(i) };
    const file = try fileOf(Row, rows, .{});
    defer gpa.free(file);
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const kept = try read(Row, file, .{}, arena.allocator());
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(rows), std.mem.sliceAsBytes(kept));
}

test "[unit] - [table reader]: the options have the defaults of a RecordBatchReader" {
    const same: zparq.RecordBatchReaderOptions = .{};
    const options: zparq.TableReaderOptions = .{};
    inline for (comptime std.meta.fieldNames(zparq.TableReaderOptions)) |name| {
        if (comptime !std.mem.eql(u8, name, "misfit")) try std.testing.expectEqualDeep(@field(same, name), @field(options, name));
    }
}

test "[failure] - [table reader]: a struct that does not fit is refused, and its field is named" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const file = try fileOf(Stored, &.{ .{ .maybe = 1 }, .{}, .{} }, .{});
    defer gpa.free(file);
    const cases = .{
        .{ struct { a: i8, other: i32 }, error.NoSuchColumn, "other" },
        .{ struct { point: struct { x: f64, z: f64 } }, error.NoSuchColumn, "point" },
        .{ struct { b: i32 }, error.TypeMismatch, "b" },
        .{ struct { a: u8 }, error.TypeMismatch, "a" },
        .{ struct { a: u64 }, error.TypeMismatch, "a" },
        .{ struct { a: f64 }, error.TypeMismatch, "a" },
        .{ struct { a: bool }, error.TypeMismatch, "a" },
        .{ struct { a: i8, c: i64 }, error.TypeMismatch, "c" },
        .{ struct { a: []const u8 }, error.TypeMismatch, "a" },
        .{ struct { a: Colour }, error.TypeMismatch, "a" },
        .{ struct { text: i32 }, error.TypeMismatch, "text" },
        .{ struct { text: []const u32 }, error.TypeMismatch, "text" },
        .{ struct { key: [5]u8 }, error.TypeMismatch, "key" },
        .{ struct { key: []const u8 }, error.TypeMismatch, "key" },
        .{ struct { key: u32 }, error.TypeMismatch, "key" },
        .{ struct { text: [3]u8 }, error.TypeMismatch, "text" },
        .{ struct { list: i16 }, error.TypeMismatch, "list" },
        .{ struct { list: Point }, error.TypeMismatch, "list" },
        .{ struct { point: []const u8 }, error.TypeMismatch, "point" },
        .{ struct { list: []const ?i8 }, error.TypeMismatch, "list" },
        .{ struct { a: i8, maybe: i64 }, error.UnexpectedNull, "maybe" },
        .{ struct { point: struct { y: f32 } }, error.UnexpectedNull, "point" },
        .{ struct { list: []const i16 }, error.UnexpectedNull, "list" },
        .{ struct { list: []const i64 }, error.UnexpectedNull, "list" },
        .{ struct { a: i8, text: enum { blue } }, error.UnknownName, "text" },
        .{ struct { names: []const Colour }, error.UnknownName, "names" },
    };
    inline for (cases) |case| {
        const Row, const expected, const name = case;
        errdefer std.debug.print("{s}\n", .{@typeName(Row)});
        var misfit: []const u8 = "";
        try std.testing.expectError(expected, read(Row, file, .{ .misfit = &misfit }, arena.allocator()));
        try std.testing.expectEqualStrings(name, misfit);
        try std.testing.expectError(expected, read(Row, file, .{}, arena.allocator()));
    }
}

test "[unit] - [table reader]: slices of columns have the defaults, and name the field of an error" {
    const file = try fileOf(Stored, &.{ .{}, .{ .a = 5, .maybe = 8 } }, .{});
    defer gpa.free(file);
    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    var table: TableReader(struct { a: i8, count: u16 = 12 }) = try .init(gpa, &reader, .{});
    defer table.deinit();
    const columns = (try table.nextColumns()).?;
    try std.testing.expectEqualSlices(i8, &.{ -3, 5 }, columns.a);
    try std.testing.expectEqualSlices(u16, &.{ 12, 12 }, columns.count);
    var misfit: []const u8 = "";
    var strict: TableReader(struct { a: i8, maybe: i64 }) = try .init(gpa, &reader, .{ .misfit = &misfit });
    defer strict.deinit();
    try std.testing.expectError(error.UnexpectedNull, strict.nextColumns());
    try std.testing.expectEqualStrings("maybe", misfit);
}

test "[unit] - [table reader]: dates and times are read as their integers, and columns without a type as nulls" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const nanos: zparq.metadata.Time = .{ .adjusted_to_utc = true, .unit = .nanos };
    const table: support.Table = try .of(arena.allocator(), .{ &[_]i32{ 1, -2 }, &[_]i32{ 3, 4 }, &[_]i64{ 5, 1 << 40 }, &[_]?i64{ 7, null }, &[_]?i32{ null, null } });
    var schema: [6]zparq.metadata.SchemaNode = undefined;
    schema[0] = .{ .name = "schema", .num_children = 5 };
    const annotations = [_]zparq.LogicalType{ .date, .{ .time = .{ .adjusted_to_utc = true, .unit = .millis } }, .{ .time = nanos }, .{ .timestamp = nanos }, .unknown };
    for (schema[1..], [_][]const u8{ "day", "milli", "nano", "stamp", "empty" }, annotations, table.fields) |*node, name, annotation, field| {
        node.* = .{ .name = name, .physical_type = field.physical_type, .repetition = if (field.nullable) .optional else .required, .logical_type = annotation };
    }
    var out: Allocating = .init(gpa);
    defer out.deinit();
    try support.writeLeaves(gpa, &out.writer, &schema, .{}, table.columns);

    const Row = struct { day: i32, milli: i64, nano: i64, stamp: ?i64 };
    const rows = try read(Row, out.written(), .{}, arena.allocator());
    try std.testing.expectEqualSlices(Row, &.{ .{ .day = 1, .milli = 3, .nano = 5, .stamp = 7 }, .{ .day = -2, .milli = 4, .nano = 1 << 40, .stamp = null } }, rows);
    inline for (.{ ?i8, ?[]const u8, ?Colour, ?Point, ?[]const Point, ?[4]u8 }) |T| {
        for (try read(struct { empty: T }, out.written(), .{}, arena.allocator())) |row| try std.testing.expect(row.empty == null);
    }
    inline for (.{ struct { nano: i32 }, struct { empty: i32 } }) |Narrow| {
        try std.testing.expectError(error.TypeMismatch, read(Narrow, out.written(), .{}, arena.allocator()));
    }
}

test "[unit] - [table reader]: ranges, filters, and row groups choose the rows, and rewind reads them again" {
    const Row = struct { id: i64, name: []const u8 };
    var rows: [1000]Row = undefined;
    for (&rows, 0..) |*row, i| row.* = .{ .id = @intCast(i), .name = texts[i % texts.len] };
    const file = try fileOf(Row, &rows, .{ .max_group_rows = 400 });
    defer gpa.free(file);
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const last = try read(Row, file, .{ .row_groups = &.{2} }, arena.allocator());
    for (rows[800..], last) |expected, actual| try expectRow(Row, expected, actual);
    const found = try read(Row, file, .{ .filter = &.{.{ .field = 0, .op = .{ .lt = .{ .signed = 100 } } }} }, arena.allocator());
    for (rows[0..400], found) |expected, actual| try expectRow(Row, expected, actual);

    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    var table: TableReader(Row) = try .init(gpa, &reader, .{ .rows = &.{ .{ .group = 0, .start = 5, .end = 7 }, .{ .group = 1, .start = 0, .end = 300 } } });
    defer table.deinit();
    for ([_]usize{ 5, 400 }) |start| for (rows[start..][0..2], (try table.next()).?[0..2]) |expected, actual| try expectRow(Row, expected, actual);
    const rest = (try table.nextColumns()).?;
    try std.testing.expectEqual(44, rest.id.len);
    for (rest.id, rest.name, 656..) |id, name, i| try expectRow(Row, rows[i], .{ .id = id, .name = name });
    try std.testing.expectEqual(null, try table.next());
    table.rewind();
    try std.testing.expectEqual(5, (try table.next()).?[0].id);
    try table.selectRows(&.{.{ .group = 2, .start = 10, .end = 11 }});
    try std.testing.expectEqual(810, (try table.next()).?[0].id);
    try std.testing.expectEqual(null, try table.nextColumns());
}

const Named = struct { colour: Colour, deep: Deep };

fn readNamed(allocator: std.mem.Allocator, file: []const u8, rows: []const Named) !void {
    var reader = try zparq.openBuffer(allocator, file, .{});
    defer reader.deinit();
    var arena: std.heap.ArenaAllocator = .init(allocator);
    defer arena.deinit();
    var table: TableReader(Named) = try .init(allocator, &reader, .{});
    defer table.deinit();
    for (rows, try table.readAll(arena.allocator())) |expected, actual| try expectRow(Named, expected, actual);
}

test "[failure] - [table reader]: a table survives every allocation failure" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(6);
    var rows: [6]Named = undefined;
    for (&rows) |*row| row.* = try random(arena.allocator(), Named, prng.random());
    const file = try fileOf(Named, &rows, .{});
    defer gpa.free(file);
    try std.testing.checkAllAllocationFailures(gpa, readNamed, .{ @as([]const u8, file), @as([]const Named, &rows) });
}

test "[failure] - [table reader]: no row goes missing when the reading goes on after a failed allocation" {
    const Row = struct { id: u32, colour: Colour, ids: []const ?u8, name: []const u8 };
    var rows: [90]Row = undefined;
    for (&rows, 0..) |*row, i| row.* = .{ .id = @intCast(i), .colour = std.enums.values(Colour)[i % 3], .ids = &.{ 1, null }, .name = texts[i % texts.len] };
    const file = try fileOf(Row, &rows, .{ .max_group_rows = 60 });
    defer gpa.free(file);
    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    var fail_at: usize = 0;
    while (true) : (fail_at += 1) {
        errdefer std.debug.print("the allocation {d} fails\n", .{fail_at});
        var failing: std.testing.FailingAllocator = .init(gpa, .{ .fail_index = fail_at });
        var table = TableReader(Row).init(failing.allocator(), &reader, .{ .max_rows = 25 }) catch continue;
        defer table.deinit();
        var at: usize = 0;
        while (true) {
            const block = table.next() catch |err| switch (err) {
                error.OutOfMemory => {
                    failing.fail_index = std.math.maxInt(usize);
                    continue;
                },
                error.CursorFailed => break,
                else => return err,
            } orelse {
                try std.testing.expectEqual(rows.len, at);
                break;
            };
            for (rows[at..][0..block.len], block) |expected, actual| try expectRow(Row, expected, actual);
            at += block.len;
        }
        if (!failing.has_induced_failure) break;
    }
    try std.testing.expect(fail_at > 20);
}
