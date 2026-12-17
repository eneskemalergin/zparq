//! What the programs of validation share: the words of a command line, the Parquet file that a
//! command reads, the new file that it writes, and the fields and the records of a file.
//!
//! A command declares its options as a struct with their defaults, and returns `error.Usage` for
//! words that it does not know. A list in that struct takes one element each time its option is
//! given. No file is written over. With `--discard` in place of the new file's name, its bytes
//! are only counted.

const std = @import("std");
const zparq = @import("zparq");

const Allocator = std.mem.Allocator;
const Init = std.process.Init;
const Io = std.Io;
const arrow = zparq.arrow;

pub const Command = struct {
    name: []const u8,
    usage: []const u8,
    run: *const fn (init: Init, args: *Arguments, out: *Io.Writer) anyerror!u8,
};

pub fn is(word: []const u8, name: []const u8) bool {
    return std.mem.eql(u8, word, name);
}

pub const Arguments = struct {
    arena: Allocator,
    rest: []const []const u8,

    pub const Error = error{ Usage, OutOfMemory };

    pub fn init(arena: Allocator, argv: []const [:0]const u8) !Arguments {
        var words: std.ArrayList([]const u8) = .empty;
        for (argv) |word| {
            const end = if (std.mem.startsWith(u8, word, "--")) std.mem.indexOfScalar(u8, word, '=') orelse word.len else word.len;
            try words.append(arena, word[0..end]);
            if (end < word.len) try words.append(arena, word[end + 1 ..]);
        }
        return .{ .arena = arena, .rest = words.items };
    }

    pub fn next(args: *Arguments) ?[]const u8 {
        if (args.rest.len == 0) return null;
        defer args.rest = args.rest[1..];
        return args.rest[0];
    }

    pub fn takeOr(args: *Arguments, comptime T: type, default: T) Error!T {
        return if (args.rest.len == 0) default else args.take(T);
    }

    pub fn take(args: *Arguments, comptime T: type) Error!T {
        if (@typeInfo(T) == .@"struct" and !@hasDecl(T, "parse")) {
            var taken: T = undefined;
            inline for (@typeInfo(T).@"struct".fields) |field| @field(taken, field.name) = try args.take(field.type);
            return taken;
        }
        const word = args.next() orelse return error.Usage;
        if (T != []const usize) return parse(T, word);
        var numbers: std.ArrayList(usize) = .empty;
        var parts = std.mem.splitScalar(u8, word, ',');
        while (parts.next()) |part| try numbers.append(args.arena, try parse(usize, part));
        return numbers.items;
    }

    fn parse(comptime T: type, word: []const u8) error{Usage}!T {
        return switch (@typeInfo(T)) {
            .int => std.fmt.parseInt(T, word, 10) catch error.Usage,
            .@"enum" => std.meta.stringToEnum(T, word) orelse error.Usage,
            .optional => |optional| if (is(word, "none")) null else try parse(optional.child, word),
            .@"struct" => T.parse(word) orelse error.Usage,
            else => word,
        };
    }

    pub fn options(args: *Arguments, comptime T: type) Error!T {
        var found: T = .{};
        var others: std.ArrayList([]const u8) = .empty;
        while (args.next()) |word| {
            const name = std.mem.cutPrefix(u8, word, "--") orelse {
                try others.append(args.arena, word);
                continue;
            };
            inline for (@typeInfo(T).@"struct".fields) |field| {
                if (names(name, field.name)) {
                    try args.set(&@field(found, field.name));
                    break;
                }
            } else return error.Usage;
        }
        args.rest = others.items;
        return found;
    }

    fn set(args: *Arguments, option: anytype) Error!void {
        const T = @TypeOf(option.*);
        if (T == bool) {
            option.* = true;
        } else if (@typeInfo(T) == .@"struct" and @hasField(T, "items")) {
            try option.append(args.arena, try args.take(std.meta.Elem(T.Slice)));
        } else option.* = try args.take(T);
    }

    fn names(option: []const u8, field: []const u8) bool {
        if (option.len != field.len) return false;
        return for (option, field) |a, b| {
            if (a != b and (a != '-' or b != '_')) break false;
        } else true;
    }
};

pub const Part = struct {
    index: usize = 0,
    count: usize = 1,

    pub fn parse(word: []const u8) ?Part {
        const index, const count = std.mem.cutScalar(u8, word, '/') orelse return null;
        const part: Part = .{
            .index = std.fmt.parseInt(usize, index, 10) catch return null,
            .count = std.fmt.parseInt(usize, count, 10) catch return null,
        };
        return if (part.index < part.count) part else null;
    }

    pub fn has(part: Part, case: usize) bool {
        return case % part.count == part.index;
    }
};

pub const Input = struct {
    io: Io,
    file: Io.File,
    reader: zparq.Reader,

    pub fn open(init: Init, path: []const u8) !Input {
        const file = try Io.Dir.cwd().openFile(init.io, path, .{});
        errdefer file.close(init.io);
        return .{ .io = init.io, .file = file, .reader = try zparq.openFile(init.gpa, init.io, file, .{}) };
    }

    pub fn close(input: *Input) void {
        input.reader.deinit();
        input.file.close(input.io);
    }
};

pub const Output = struct {
    io: Io,
    buffer: [65_536]u8 = undefined,
    sink: union(enum) { file: Io.File.Writer, count: Io.Writer.Discarding } = undefined,

    pub fn open(output: *Output, path: ?[]const u8) !*Io.Writer {
        const name = path orelse {
            output.sink = .{ .count = .init(&output.buffer) };
            return &output.sink.count.writer;
        };
        const file = try Io.Dir.cwd().createFile(output.io, name, .{ .exclusive = true });
        output.sink = .{ .file = file.writerStreaming(output.io, &output.buffer) };
        return &output.sink.file.interface;
    }

    pub fn close(output: *Output) void {
        if (output.sink == .file) output.sink.file.file.close(output.io);
    }

    pub fn report(output: *const Output, out: *Io.Writer, rows: i64) !void {
        if (output.sink == .count) try out.print("rows={d} bytes={d}\n", .{ rows, output.sink.count.fullCount() });
    }
};

pub const Fields = struct {
    columns: []const zparq.metadata.Column,
    first: usize = 0,
    number: usize = 0,

    pub const Field = struct { number: usize, first: usize, leaves: []const zparq.metadata.Column };

    pub fn next(fields: *Fields) ?Field {
        const first = fields.first;
        if (first == fields.columns.len) return null;
        const path = fields.columns[first].path;
        var end = first + 1;
        if (path.len > 1) while (end < fields.columns.len and fields.columns[end].path.len > 1 and is(fields.columns[end].path[0], path[0])) {
            end += 1;
        };
        defer {
            fields.first = end;
            fields.number += 1;
        }
        return .{ .number = fields.number, .first = first, .leaves = fields.columns[first..end] };
    }
};

pub fn valueOf(batch: *const zparq.ColumnChunk, slot: usize) []const u8 {
    switch (batch.physical_type) {
        .boolean => return if (batch.boolean(slot)) "\x01" else "\x00",
        .byte_array, .fixed_len_byte_array => return batch.byteArray(slot),
        else => |physical| {
            const width = physical.fixedWidth(0).?;
            return batch.valueBytes()[slot * width ..][0..width];
        },
    }
}

pub fn streamOf(reader: anytype) !arrow.Stream {
    var owned = reader;
    errdefer owned.deinit();
    return switch (@TypeOf(reader)) {
        zparq.RecordBatchReader => arrow.exportRecordStream(owned),
        zparq.ipc.FileReader => zparq.ipc.exportFileStream(owned),
        zparq.ipc.StreamReader => zparq.ipc.exportStream(owned),
        else => comptime unreachable,
    };
}

pub fn schemaOf(stream: *arrow.Stream) !arrow.Schema {
    var schema: arrow.Schema = .{};
    if (stream.get_schema.?(stream, &schema) != 0) return error.StreamFailed;
    return schema;
}

// --- Tests ---

test "[unit] - [arguments]: options stand anywhere, and the other words stay in their order" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const Options = struct {
        page_rows: usize = 1,
        v2: bool = false,
        digest: bool = false,
        level: ?i32 = 3,
        fields: []const usize = &.{},
        filter: std.ArrayList([]const u8) = .empty,
        column: std.ArrayList(struct { path: []const u8, codec: ?zparq.Codec }) = .empty,
        part: Part = .{},
    };
    const words = [_][:0]const u8{ "in", "--page-rows=10", "--v2", "--filter", "0 eq 1", "out", "--fields", "0,3", "--column", "a.b", "none", "--filter=x=y", "--column", "c", "zstd", "--level", "none", "--part", "1/4", "7" };
    var args: Arguments = try .init(arena.allocator(), &words);
    const options = try args.options(Options);
    try std.testing.expectEqual(10, options.page_rows);
    try std.testing.expect(options.v2 and !options.digest);
    try std.testing.expectEqual(null, options.level);
    try std.testing.expectEqualSlices(usize, &.{ 0, 3 }, options.fields);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "0 eq 1", "x=y" }), options.filter.items);
    try std.testing.expectEqualStrings("a.b", options.column.items[0].path);
    try std.testing.expectEqual(null, options.column.items[0].codec);
    try std.testing.expectEqual(.zstd, options.column.items[1].codec);
    try std.testing.expect(options.part.has(5) and !options.part.has(4));
    try std.testing.expectEqualStrings("in", try args.take([]const u8));
    try std.testing.expectEqualStrings("out", try args.take([]const u8));
    try std.testing.expectEqual(7, try args.takeOr(usize, 0));
    try std.testing.expectEqual(0, try args.takeOr(usize, 0));
}

test "[failure] - [arguments]: an unknown option, a missing value, and a wrong one are errors of usage" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const Options = struct { rows: usize = 0, codec: zparq.Codec = .zstd, part: Part = .{} };
    for ([_][]const [:0]const u8{ &.{"--row"}, &.{"--rows"}, &.{"--rows=many"}, &.{ "--codec", "zst" }, &.{"--part=4/4"}, &.{"--part=0"} }) |words| {
        var args: Arguments = try .init(arena.allocator(), words);
        try std.testing.expectError(error.Usage, args.options(Options));
    }
    var none: Arguments = try .init(arena.allocator(), &.{});
    try std.testing.expectError(error.Usage, none.take([]const u8));
}

test "[unit] - [fields]: the leaves of a group belong to one field, and those of its neighbors to others" {
    const paths = [_][]const []const u8{ &.{"a"}, &.{"a"}, &.{ "b", "x" }, &.{ "b", "y", "z" }, &.{ "c", "x" }, &.{"d"} };
    var columns: [paths.len]zparq.metadata.Column = undefined;
    for (&columns, paths) |*column, path| column.* = .{ .node = 0, .path = path, .physical_type = .int32, .type_length = 0, .max_definition_level = 0, .max_repetition_level = 0, .element_definition_level = 0 };
    var fields: Fields = .{ .columns = &columns };
    for ([_]usize{ 1, 1, 2, 1, 1 }, [_]usize{ 0, 1, 2, 4, 5 }, 0..) |leaves, first, number| {
        const field = fields.next().?;
        try std.testing.expectEqual(leaves, field.leaves.len);
        try std.testing.expectEqual(first, field.first);
        try std.testing.expectEqual(number, field.number);
    }
    try std.testing.expectEqual(null, fields.next());
}
