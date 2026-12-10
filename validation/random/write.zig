//! Writes the table of a case as Parquet: its source, or what was read of a file of it.

const std = @import("std");
const zparq = @import("zparq");

const cells = @import("cells.zig");
const ipc = @import("ipc.zig");
const Case = @import("case.zig").Case;

const RecordBatchReader = zparq.RecordBatchReader;
const Sink = std.Io.Writer;
const arrow = zparq.arrow;
const writers = zparq.writer;

/// Any options under which a writer takes every sound table. Most tables of `long` values get
/// large Snappy pages, which are read in parts.
pub fn chooseOptions(case: *Case, long: bool) writers.WriterOptions {
    const random = case.random;
    const large = long and !case.oneIn(3);
    const compression = if (large) .snappy else chooseCodec(random);
    const encodings: writers.Encodings = .{
        .integer = random.enumValue(writers.IntegerEncoding),
        .byte_array = random.enumValue(writers.ByteArrayEncoding),
        .float = random.enumValue(writers.FloatEncoding),
        .fixed_len_byte_array = random.enumValue(writers.FixedLenEncoding),
        .boolean = random.enumValue(writers.BooleanEncoding),
    };
    return .{
        .compression = compression,
        .compression_level = chooseLevel(random, compression),
        .page_version = if (large) .v1 else random.enumValue(writers.PageVersion),
        .encodings = if (random.boolean()) .{} else encodings,
        .dictionary = random.enumValue(writers.DictionaryPolicy),
        .max_dictionary_page_bytes = case.usually(1 << 20, 1, 400),
        .coalesce_pages = case.oneIn(4),
        .max_page_rows = if (large) 20_000 else case.usually(20_000, 1, 60),
        // A long value has up to 12,000 bytes, and any other 56, beside 18 for its length and
        // levels.
        .max_page_bytes = if (large) 1 << 20 else if (long) case.usually(1 << 20, 12_100, 60_000) else case.usually(1 << 20, 80, 900),
        .checksums = random.boolean(),
        .statistics = random.boolean(),
        .page_index = random.boolean(),
        .truncate_bounds = if (random.boolean()) null else random.intRangeAtMost(usize, 1, 8),
        .max_bound_bytes = if (case.oneIn(4)) random.uintAtMost(usize, 10) else 4096,
    };
}

fn chooseCodec(random: std.Random) zparq.Codec {
    return ([_]zparq.Codec{ .snappy, .snappy, .zstd, .lz4_raw, .uncompressed, .gzip, .brotli, .lz4 })[random.uintLessThan(usize, 8)];
}

fn chooseLevel(random: std.Random, codec: zparq.Codec) ?i32 {
    return switch (codec) {
        .zstd => if (random.boolean()) null else random.intRangeAtMost(i32, 1, 4),
        .brotli => random.intRangeAtMost(i32, 0, 4),
        else => null,
    };
}

pub fn describe(case: *Case, o: writers.WriterOptions) ![]const u8 {
    return std.fmt.allocPrint(case.arena, "{t} {t}, dictionary {t} to {d}, {t}/{t}/{t}/{t}/{t}, pages of {d} rows or {d} bytes{s}{s}{s}{s}, bounds {?d}/{d}", .{ o.compression, o.page_version, o.dictionary, o.max_dictionary_page_bytes, o.encodings.integer, o.encodings.byte_array, o.encodings.float, o.encodings.fixed_len_byte_array, o.encodings.boolean, o.max_page_rows, o.max_page_bytes, if (o.coalesce_pages) " together" else "", if (o.checksums) ", checksums" else "", if (o.statistics) ", statistics" else "", if (o.page_index) ", page index" else "", o.truncate_bounds, o.max_bound_bytes });
}

/// Settings of their own for some of the leaves.
fn chooseColumns(case: *Case, reader: *const zparq.Reader) ![]const writers.ColumnOptions {
    const random = case.random;
    var list: std.ArrayList(writers.ColumnOptions) = .empty;
    for (reader.metadata.columns) |column| {
        if (!case.oneIn(4)) continue;
        const encodings: []const zparq.Encoding = switch (column.physical_type) {
            .int32, .int64 => &.{ .plain, .delta_binary_packed, .byte_stream_split },
            .float, .double => &.{ .plain, .byte_stream_split },
            .byte_array => &.{ .plain, .delta_length_byte_array, .delta_byte_array },
            .fixed_len_byte_array => &.{ .plain, .byte_stream_split, .delta_byte_array },
            .boolean => &.{ .plain, .rle },
            else => continue,
        };
        const codec: ?zparq.Codec = if (random.boolean()) null else chooseCodec(random);
        try list.append(case.arena, .{
            .path = try std.mem.join(case.arena, ".", column.path),
            .compression = codec,
            .compression_level = if (codec) |named| chooseLevel(random, named) else null,
            .encoding = if (random.boolean()) encodings[random.uintLessThan(usize, encodings.len)] else null,
            .dictionary = if (random.boolean()) null else column.physical_type != .boolean and random.boolean(),
        });
    }
    return list.items;
}

/// The source, by a `RecordWriter`.
pub fn source(case: *Case, sink: *Sink, options: writers.RecordWriterOptions, ends_group: []const bool) !void {
    var writer = try writers.RecordWriter.init(case.gpa, sink, case.source.schema, options);
    defer writer.deinit();
    try case.source.write(case, &writer, ends_group);
}

/// Every row group of `reader`, by a `Writer`: a flat field from the views of a stream, which
/// may be dictionaries, and other leaves as whole columns.
pub fn columns(case: *Case, reader: *zparq.Reader, sink: *Sink, given: writers.WriterOptions) !void {
    const random = case.random;
    const gpa = case.gpa;
    var options = given;
    options.columns = try chooseColumns(case, reader);
    var writer = try writers.Writer.initSchema(gpa, sink, reader.metadata.schema, options);
    defer writer.deinit();
    for (reader.metadata.row_groups, 0..) |group, g| {
        if (group.num_rows == 0) continue;
        try writer.beginRowGroup(@intCast(group.num_rows));
        for (reader.metadata.columns, 0..) |column, leaf| {
            const flat = column.max_repetition_level == 0 and column.max_definition_level <= 1;
            if (flat and column.path.len == 1 and !case.oneIn(4)) {
                const field = [_]usize{case.source.leaves[leaf].field};
                const dictionary = column.physical_type == .byte_array and random.boolean();
                var stream = try RecordBatchReader.init(gpa, reader, .{ .fields = &field, .row_groups = &.{g}, .max_rows = case.usually(65_536, 1, 400), .dictionary_fields = if (dictionary) &field else &.{} });
                defer stream.deinit();
                while (try stream.next()) |batch| try writer.appendColumn(batch.columns[0]);
            } else {
                var batch = try reader.readColumn(gpa, g, leaf, .{});
                defer batch.deinit(gpa);
                if (flat and random.boolean()) {
                    const half = batch.rowCount() / 2;
                    if (half > 0) try writer.appendColumn(.{ .batch = &batch, .offset = 0, .len = half });
                    try writer.appendColumn(.{ .batch = &batch, .offset = half, .len = batch.rowCount() - half });
                } else try writer.appendLeaf(&batch);
            }
            try writer.endColumn();
        }
    }
    try writer.finish();
}

/// A table of flat fields, by a `BufferedWriter`: the source's arrays imported, if all are of
/// types that both formats have, or the batches of a stream.
pub fn buffered(case: *Case, reader: *const zparq.Reader, sink: *Sink, options: writers.WriterOptions) !void {
    const random = case.random;
    const gpa = case.gpa;
    const leaves = reader.metadata.columns;
    const fields = try case.arena.alloc(writers.Field, leaves.len);
    var dictionaries: std.ArrayList(usize) = .empty;
    var imports = case.source.sound and !case.oneIn(4);
    for (fields, leaves, 0..) |*field, column, i| {
        const type_of = case.source.typeOf(i);
        field.* = .{ .name = column.path[0], .physical_type = column.physical_type, .type_length = @intCast(@max(0, column.type_length)), .nullable = column.max_definition_level > 0, .utf8 = cells.kindOf(type_of) == .bytes and cells.isText(type_of) };
        if (column.physical_type == .byte_array and random.boolean()) try dictionaries.append(case.arena, i);
        imports = imports and cells.isPrimitive(type_of);
    }
    var writer = try writers.BufferedWriter.init(gpa, sink, fields, .{ .writer = options, .max_group_rows = case.usually(65_536, 1, 300) });
    defer writer.deinit();
    if (imports) {
        for (case.source.arrays) |array| {
            const batches = try case.arena.alloc(zparq.ColumnChunk, leaves.len);
            const views = try case.arena.alloc(zparq.ColumnView, leaves.len);
            @memset(batches, .{});
            defer for (batches) |*batch| batch.deinit(gpa);
            for (batches, views, 0..) |*batch, *view, field| {
                batch.* = try import(case, array, field);
                view.* = .{ .batch = batch, .offset = 0, .len = batch.rowCount() };
            }
            try writer.writeBatch(views);
        }
    } else {
        var stream = try RecordBatchReader.init(gpa, reader, .{ .max_rows = case.usually(65_536, 1, 400), .dictionary_fields = dictionaries.items });
        defer stream.deinit();
        while (try stream.next()) |batch| {
            try writer.writeBatch(batch.columns);
            if (case.oneIn(20)) try writer.flush();
        }
    }
    try writer.finish();
}

/// A field of one of the source's arrays as a column. Arrow and Parquet have the same values
/// of its type.
pub fn import(case: *Case, array: *const arrow.Array, field: usize) !zparq.ColumnChunk {
    var child = array.children.?[field].*;
    var schema = case.source.typeOf(field).*;
    child.release = &keepArray;
    schema.release = &keepSchema;
    return arrow.importArray(case.gpa, &child, &schema);
}

// The arena holds the arrays that these release.
fn keepArray(_: *arrow.Array) callconv(.c) void {}
fn keepSchema(_: *arrow.Schema) callconv(.c) void {}

/// The records of `reader`, from its Arrow stream into a `RecordWriter`.
pub fn records(case: *Case, reader: *const zparq.Reader, sink: *Sink, options: writers.WriterOptions) !void {
    var views: std.ArrayList(usize) = .empty;
    for (case.source.fields) |field| if (cells.kindOf(case.source.typeOf(field)) == .bytes and case.random.boolean()) try views.append(case.arena, field);
    var stream = try exportRecords(case, reader, .{ .view_fields = views.items, .large_offsets = case.random.boolean(), .max_rows = case.usually(65_536, 1, 200) });
    defer stream.release.?(&stream);
    try arrays(case, &stream, sink, options);
}

/// The source as an Arrow IPC stream, and from there into a `RecordWriter`.
pub fn ipcStream(case: *Case, sink: *Sink, options: writers.WriterOptions) !void {
    var bytes: Sink.Allocating = .init(case.gpa);
    defer bytes.deinit();
    try ipc.writeSource(case, zparq.ipc.StreamWriter, &bytes.writer);
    var input: std.Io.Reader = .fixed(bytes.written());
    var reader = try zparq.ipc.StreamReader.init(case.gpa, &input, .{});
    var stream = zparq.ipc.exportStream(reader) catch |err| {
        reader.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    try arrays(case, &stream, sink, options);
}

fn arrays(case: *Case, stream: *arrow.Stream, sink: *Sink, options: writers.WriterOptions) !void {
    var schema = try schemaOf(stream);
    defer schema.release.?(&schema);
    var writer = try writers.RecordWriter.init(case.gpa, sink, &schema, .{ .writer = options, .max_group_rows = case.usually(1 << 20, 1, 300) });
    defer writer.deinit();
    try writer.writeStream(stream);
    try writer.finish();
}

pub fn exportRecords(case: *Case, reader: *const zparq.Reader, options: zparq.RecordBatchReaderOptions) !arrow.Stream {
    var stream = try RecordBatchReader.init(case.gpa, reader, options);
    return arrow.exportRecordStream(stream) catch |err| {
        stream.deinit();
        return err;
    };
}

pub fn schemaOf(stream: *arrow.Stream) !arrow.Schema {
    var schema: arrow.Schema = .{};
    if (stream.get_schema.?(stream, &schema) != 0) return error.StreamFailed;
    return schema;
}
