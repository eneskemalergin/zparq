//! Two commands that write the columns of a Parquet file as a new one: `rewrite` by a `Writer`,
//! which keeps the row groups, and `ingest` by a `BufferedWriter`, which gets small batches and
//! makes row groups of its own.
//!
//! `rewrite` names the columns as a list of fields and writes the views of a cursor, if all of
//! them are flat and of types that such a list can say. Otherwise, or with an annotation, it
//! writes whole columns under the schema of the source.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("../support.zig");

const Init = std.process.Init;
const SchemaNode = zparq.metadata.SchemaNode;
const writers = zparq.writer;

pub const commands = [_]support.Command{
    .{ .name = "rewrite", .run = rewrite, .usage =
    \\SOURCE DEST|--discard [CODEC [immediate|buffered [COLUMN...]]] [OPTION...]
    \\  --level N                      the level of the codec
    \\  --page-v2                      data pages of version 2
    \\  --page-rows N                  the most rows of a page
    \\  --dictionary off|byte_arrays|all|auto
    \\  --dictionary-bytes N           the most bytes of a dictionary page
    \\  --integer, --byte-array, --float, --fixed-len, --boolean ENCODING
    \\  --statistics on|off
    \\  --page-index on|off
    \\  --truncate-bounds N            the most bytes of the bound of a byte array
    \\  --max-bound-bytes N            the most bytes of a bound that is written
    \\  --annotate NAME:json|enum|bson
    },
    .{ .name = "ingest", .run = ingest, .usage = "SOURCE DEST|--discard CODEC BATCH_ROWS GROUP_ROWS" },
};

const Options = struct {
    discard: bool = false,
    level: ?i32 = null,
    page_v2: bool = false,
    page_rows: usize = defaults.max_page_rows,
    dictionary: writers.DictionaryPolicy = defaults.dictionary,
    dictionary_bytes: usize = defaults.max_dictionary_page_bytes,
    integer: writers.IntegerEncoding = .plain,
    byte_array: writers.ByteArrayEncoding = .plain,
    float: writers.FloatEncoding = .plain,
    fixed_len: writers.FixedLenEncoding = .plain,
    boolean: writers.BooleanEncoding = .plain,
    statistics: Switch = .on,
    page_index: Switch = .on,
    truncate_bounds: ?usize = null,
    max_bound_bytes: usize = defaults.max_bound_bytes,
    annotate: std.ArrayList([]const u8) = .empty,

    const Switch = enum { off, on };
    const defaults: writers.WriterOptions = .{};
};

fn rewrite(init: Init, args: *support.Arguments, out: *std.Io.Writer) !u8 {
    const arena = init.arena.allocator();
    const options = try args.options(Options);
    var input: support.Input = try .open(init, try args.take([]const u8));
    defer input.close();
    const reader = &input.reader;
    const path = if (options.discard) null else try args.take([]const u8);
    const codec = try args.takeOr(zparq.Codec, .uncompressed);
    const pages = try args.takeOr(enum { immediate, buffered }, if (codec == .uncompressed) .immediate else .buffered);
    const names = args.rest;

    const columns = try arena.alloc(usize, if (names.len > 0) names.len else reader.metadata.columns.len);
    for (columns, 0..) |*column, i| column.* = if (names.len > 0) reader.findColumn(names[i]) orelse return error.MissingColumn else i;
    const fields = try arena.alloc(writers.Field, columns.len);
    const flat = for (fields, columns) |*field, column| {
        field.* = fieldOf(reader, column) orelse break false;
    } else options.annotate.items.len == 0;
    if (!flat and names.len > 0) return error.UnsupportedProjection;

    var output: support.Output = .{ .io = init.io };
    const sink = try output.open(path);
    defer output.close();
    const settings: writers.WriterOptions = .{
        .compression = codec,
        .compression_level = options.level,
        .page_version = if (options.page_v2) .v2 else .v1,
        .max_page_rows = options.page_rows,
        .coalesce_pages = pages == .buffered,
        .dictionary = options.dictionary,
        .max_dictionary_page_bytes = options.dictionary_bytes,
        .encodings = .{ .integer = options.integer, .byte_array = options.byte_array, .float = options.float, .fixed_len_byte_array = options.fixed_len, .boolean = options.boolean },
        .statistics = options.statistics == .on,
        .page_index = options.page_index == .on,
        .truncate_bounds = options.truncate_bounds,
        .max_bound_bytes = options.max_bound_bytes,
    };
    var writer: writers.Writer = if (flat) try .init(init.gpa, sink, fields, settings) else try .initSchema(init.gpa, sink, try annotated(arena, reader.metadata.schema, options.annotate.items), settings);
    defer writer.deinit();
    for (reader.metadata.row_groups, 0..) |group, g| {
        if (group.num_rows == 0) continue;
        try writer.beginRowGroup(@intCast(group.num_rows));
        for (columns) |column| {
            if (flat) {
                var cursor: zparq.ColumnCursor = try .init(reader, g, column, .{});
                defer cursor.deinit();
                while (try cursor.next()) |view| try writer.appendColumn(view);
            } else {
                var batch = try reader.readColumn(init.gpa, g, column, .{});
                defer batch.deinit(init.gpa);
                try writer.appendLeaf(&batch);
            }
            try writer.endColumn();
        }
    }
    try writer.finish();
    try output.report(out, reader.metadata.num_rows);
    return 0;
}

fn ingest(init: Init, args: *support.Arguments, out: *std.Io.Writer) !u8 {
    const arena = init.arena.allocator();
    const options = try args.options(struct { discard: bool = false });
    var input: support.Input = try .open(init, try args.take([]const u8));
    defer input.close();
    const reader = &input.reader;
    const path = if (options.discard) null else try args.take([]const u8);
    const codec = try args.take(zparq.Codec);
    const batch_rows = @max(1, try args.take(usize));
    const group_rows = try args.take(usize);

    const fields = try arena.alloc(writers.Field, reader.metadata.columns.len);
    for (fields, 0..) |*field, column| field.* = fieldOf(reader, column) orelse return error.UnsupportedType;
    const views = try arena.alloc(zparq.ColumnView, fields.len);
    const batches = try arena.alloc(zparq.ColumnChunk, fields.len);
    @memset(batches, .{});
    defer for (batches) |*batch| batch.deinit(init.gpa);
    var output: support.Output = .{ .io = init.io };
    const sink = try output.open(path);
    defer output.close();
    var writer: writers.BufferedWriter = try .init(init.gpa, sink, fields, .{ .max_group_rows = group_rows, .writer = .{ .compression = codec } });
    defer writer.deinit();
    for (reader.metadata.row_groups, 0..) |group, g| {
        for (batches, 0..) |*batch, column| try reader.readColumnInto(init.gpa, g, column, .{}, batch);
        const rows: usize = @intCast(group.num_rows);
        var row: usize = 0;
        while (row < rows) : (row += batch_rows) {
            for (views, batches) |*view, *batch| view.* = .{ .batch = batch, .offset = row, .len = @min(batch_rows, rows - row) };
            try writer.writeBatch(views);
        }
    }
    try writer.finish();
    try output.report(out, reader.metadata.num_rows);
    return 0;
}

fn fieldOf(reader: *const zparq.Reader, number: usize) ?writers.Field {
    const column = reader.metadata.columns[number];
    const node = reader.metadata.schema[column.node];
    if (column.path.len > 1 or column.max_repetition_level > 0) return null;
    const text = if (node.logical_type) |logical| logical == .string else node.converted_type == .utf8;
    if (!text and (node.logical_type != null or node.converted_type != null)) return null;
    return .{ .name = node.name, .physical_type = column.physical_type, .type_length = @intCast(column.type_length), .nullable = column.max_definition_level > 0, .utf8 = text };
}

fn annotated(arena: std.mem.Allocator, schema: []const SchemaNode, annotations: []const []const u8) ![]const SchemaNode {
    const nodes = try arena.dupe(SchemaNode, schema);
    for (annotations) |text| {
        const name, const kind = std.mem.cutScalar(u8, text, ':') orelse return error.Usage;
        const node = for (nodes) |*node| {
            if (support.is(node.name, name)) break node;
        } else return error.MissingColumn;
        node.converted_type = null;
        node.logical_type = switch (std.meta.stringToEnum(enum { json, @"enum", bson }, kind) orelse return error.Usage) {
            .json => .json,
            .@"enum" => .@"enum",
            .bson => .bson,
        };
    }
    return nodes;
}
