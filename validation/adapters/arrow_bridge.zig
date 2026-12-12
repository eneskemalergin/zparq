//! C Data round-trip adapter for independent interoperability checks.

const std = @import("std");
const zparq = @import("zparq");

export fn zparq_roundtrip(array: *const zparq.arrow.Array, schema: *const zparq.arrow.Schema, out_array: *zparq.arrow.Array, out_schema: *zparq.arrow.Schema) c_int {
    const allocator = std.heap.page_allocator;
    var batch = zparq.arrow.importArray(allocator, array, schema) catch return 1;
    defer batch.deinit(allocator);
    const result = zparq.arrow.exportBatch(allocator, &batch, "value") catch return 2;
    out_array.* = result.array;
    out_schema.* = result.schema;
    return 0;
}

export fn zparq_open_reader(bytes: [*]const u8, length: usize) ?*zparq.Reader {
    const allocator = std.heap.page_allocator;
    const reader = allocator.create(zparq.Reader) catch return null;
    reader.* = zparq.openBuffer(allocator, bytes[0..length], .{}) catch {
        allocator.destroy(reader);
        return null;
    };
    return reader;
}

export fn zparq_close_reader(reader: *zparq.Reader) void {
    reader.deinit();
    std.heap.page_allocator.destroy(reader);
}

export fn zparq_open_stream(reader: *zparq.Reader, column: usize, stream: *zparq.arrow.Stream) c_int {
    var records = zparq.RecordBatchReader.init(std.heap.page_allocator, reader, .{ .fields = &.{column}, .row_groups = &.{0}, .max_rows = 3 }) catch return 1;
    stream.* = zparq.arrow.exportRecordStream(records) catch {
        records.deinit();
        return 1;
    };
    return 0;
}

/// Exports one top-level byte-array field of every row group as a stream of
/// dictionary arrays, at most 700 rows each.
export fn zparq_open_dictionary_stream(reader: *zparq.Reader, column: usize, stream: *zparq.arrow.Stream) c_int {
    const fields = [_]usize{column};
    var records = zparq.RecordBatchReader.init(std.heap.page_allocator, reader, .{ .fields = &fields, .dictionary_fields = &fields, .max_rows = 700 }) catch return 1;
    stream.* = zparq.arrow.exportRecordStream(records) catch {
        records.deinit();
        return 1;
    };
    return 0;
}

/// Exports one top-level field of every row group as a stream of arrays with
/// 64-bit offsets, at most 700 rows each.
export fn zparq_open_large_stream(reader: *zparq.Reader, column: usize, stream: *zparq.arrow.Stream) c_int {
    const fields = [_]usize{column};
    var records = zparq.RecordBatchReader.init(std.heap.page_allocator, reader, .{ .fields = &fields, .large_offsets = true, .max_rows = 700 }) catch return 1;
    stream.* = zparq.arrow.exportRecordStream(records) catch {
        records.deinit();
        return 1;
    };
    return 0;
}

/// Exports one top-level byte-array field of every row group as a stream of
/// binary or utf-8 view arrays, at most 700 rows each.
export fn zparq_open_view_stream(reader: *zparq.Reader, column: usize, stream: *zparq.arrow.Stream) c_int {
    const fields = [_]usize{column};
    var records = zparq.RecordBatchReader.init(std.heap.page_allocator, reader, .{ .fields = &fields, .view_fields = &fields, .max_rows = 700 }) catch return 1;
    stream.* = zparq.arrow.exportRecordStream(records) catch {
        records.deinit();
        return 1;
    };
    return 0;
}

/// A file-backed stream: the file and its reader stay open until the stream is
/// released, after the inner stream that borrows the reader.
const FileStream = struct {
    allocator: std.mem.Allocator,
    file: std.Io.File,
    reader: zparq.Reader,
    inner: zparq.arrow.Stream,
};

/// The file backend for a single-threaded process; positional reads need no task pool.
var single_threaded: std.Io.Threaded = .init_single_threaded;

/// Opens the Parquet file at `path` by positional reads and exports the
/// batches of the top-level fields `fields` as a stream of struct arrays, in
/// row group order. Releasing the stream closes the file. Arrays returned by
/// the stream stay valid after the stream is released.
export fn zparq_open_file_stream(path: [*:0]const u8, fields: [*]const usize, count: usize, stream: *zparq.arrow.Stream) c_int {
    stream.* = openFileStream(std.mem.span(path), .{ .fields = fields[0..count] }) catch return 1;
    return 0;
}

/// `zparq_open_file_stream` for every field, in arrays of at most `rows` rows. Returns null, or
/// the name of the error.
export fn zparq_open_file_rows(path: [*:0]const u8, rows: usize, stream: *zparq.arrow.Stream) ?[*:0]const u8 {
    stream.* = openFileStream(std.mem.span(path), .{ .max_rows = rows }) catch |err| return @errorName(err);
    return null;
}

fn openFileStream(path: []const u8, options: zparq.RecordBatchReaderOptions) !zparq.arrow.Stream {
    const allocator = std.heap.page_allocator;
    const io = single_threaded.io();
    const owned = try allocator.create(FileStream);
    errdefer allocator.destroy(owned);
    owned.allocator = allocator;
    owned.file = try std.Io.Dir.cwd().openFile(io, path, .{});
    errdefer owned.file.close(io);
    owned.reader = try zparq.openFile(allocator, io, owned.file, .{});
    errdefer owned.reader.deinit();
    var records = try zparq.RecordBatchReader.init(allocator, &owned.reader, options);
    errdefer records.deinit();
    owned.inner = try zparq.arrow.exportRecordStream(records);
    return .{ .get_schema = fileSchema, .get_next = fileNext, .get_last_error = fileError, .release = releaseFileStream, .private_data = owned };
}

fn fileOwner(stream: *zparq.arrow.Stream) *FileStream {
    return @ptrCast(@alignCast(stream.private_data.?));
}

fn fileSchema(stream: *zparq.arrow.Stream, schema: *zparq.arrow.Schema) callconv(.c) c_int {
    return fileOwner(stream).inner.get_schema.?(&fileOwner(stream).inner, schema);
}

fn fileNext(stream: *zparq.arrow.Stream, array: *zparq.arrow.Array) callconv(.c) c_int {
    return fileOwner(stream).inner.get_next.?(&fileOwner(stream).inner, array);
}

fn fileError(stream: *zparq.arrow.Stream) callconv(.c) ?[*:0]const u8 {
    return fileOwner(stream).inner.get_last_error.?(&fileOwner(stream).inner);
}

fn releaseFileStream(stream: *zparq.arrow.Stream) callconv(.c) void {
    const owned = fileOwner(stream);
    const io = single_threaded.io();
    const allocator = owned.allocator;
    owned.inner.release.?(&owned.inner);
    owned.reader.deinit();
    owned.file.close(io);
    allocator.destroy(owned);
    stream.release = null;
    stream.private_data = null;
}

export fn zparq_read_group(reader: *zparq.Reader, group: usize, array: *zparq.arrow.Array, schema: *zparq.arrow.Schema) c_int {
    const result = zparq.readRowGroup(std.heap.page_allocator, reader, group) catch |err| {
        std.debug.print("record export: {s}\n", .{@errorName(err)});
        return 1;
    };
    array.* = result.array;
    schema.* = result.schema;
    return 0;
}

export fn zparq_read_columns(reader: *zparq.Reader, group: usize, columns: [*]const usize, length: usize, array: *zparq.arrow.Array, schema: *zparq.arrow.Schema) c_int {
    const result = zparq.readRowGroupFields(std.heap.page_allocator, reader, group, columns[0..length]) catch return 1;
    array.* = result.array;
    schema.* = result.schema;
    return 0;
}

/// Writes the struct array of Arrow records, borrowed for the call, as a Parquet
/// file with the record writer.
export fn zparq_write_records(array: *const zparq.arrow.Array, schema: *const zparq.arrow.Schema, destination: [*]u8, capacity: usize, written: *usize) c_int {
    written.* = 0;
    var sink = std.Io.Writer.fixed(destination[0..capacity]);
    var writer = zparq.writer.RecordWriter.init(std.heap.page_allocator, &sink, schema, .{}) catch return 2;
    defer writer.deinit();
    writer.writeArray(array) catch return 3;
    writer.finish() catch return 4;
    written.* = sink.buffered().len;
    return 0;
}

export fn zparq_write_array(array: *const zparq.arrow.Array, schema: *const zparq.arrow.Schema, destination: [*]u8, capacity: usize, written: *usize) c_int {
    written.* = 0;
    const allocator = std.heap.page_allocator;
    var batch = zparq.arrow.importArray(allocator, array, schema) catch return 1;
    defer batch.deinit(allocator);
    var sink = std.Io.Writer.fixed(destination[0..capacity]);
    const fields = [_]zparq.writer.Field{.{ .name = "value", .physical_type = batch.physical_type, .type_length = batch.type_length }};
    var writer = zparq.writer.Writer.init(allocator, &sink, &fields, .{}) catch return 2;
    defer writer.deinit();
    writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = batch.valueCount() }}) catch return 3;
    writer.finish() catch return 4;
    written.* = sink.buffered().len;
    return 0;
}
