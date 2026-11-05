//! C Data round-trip adapter for independent interoperability checks.

const std = @import("std");
const zarrow = @import("zarrow");

export fn zarrow_roundtrip(array: *const zarrow.arrow.Array, schema: *const zarrow.arrow.Schema, out_array: *zarrow.arrow.Array, out_schema: *zarrow.arrow.Schema) c_int {
    const allocator = std.heap.page_allocator;
    var batch = zarrow.arrow.importArray(allocator, array, schema) catch return 1;
    defer batch.deinit(allocator);
    const result = zarrow.arrow.exportBatch(allocator, &batch, "value") catch return 2;
    out_array.* = result.array;
    out_schema.* = result.schema;
    return 0;
}

export fn zarrow_open_reader(bytes: [*]const u8, length: usize) ?*zarrow.Reader {
    const allocator = std.heap.page_allocator;
    const reader = allocator.create(zarrow.Reader) catch return null;
    reader.* = zarrow.openBuffer(allocator, bytes[0..length], .{}) catch {
        allocator.destroy(reader);
        return null;
    };
    return reader;
}

export fn zarrow_close_reader(reader: *zarrow.Reader) void {
    reader.deinit();
    std.heap.page_allocator.destroy(reader);
}

export fn zarrow_open_stream(reader: *zarrow.Reader, column: usize, stream: *zarrow.arrow.Stream) c_int {
    var records = zarrow.RecordBatchReader.init(std.heap.page_allocator, reader, .{ .fields = &.{column}, .row_groups = &.{0}, .max_rows = 3 }) catch return 1;
    stream.* = zarrow.arrow.exportRecordStream(records) catch {
        records.deinit();
        return 1;
    };
    return 0;
}

/// Exports one top-level byte-array field of every row group as a stream of
/// dictionary arrays, at most 700 rows each.
export fn zarrow_open_dictionary_stream(reader: *zarrow.Reader, column: usize, stream: *zarrow.arrow.Stream) c_int {
    const fields = [_]usize{column};
    var records = zarrow.RecordBatchReader.init(std.heap.page_allocator, reader, .{ .fields = &fields, .dictionary_fields = &fields, .max_rows = 700 }) catch return 1;
    stream.* = zarrow.arrow.exportRecordStream(records) catch {
        records.deinit();
        return 1;
    };
    return 0;
}

/// Exports one top-level byte-array field of every row group as a stream of
/// binary or utf-8 view arrays, at most 700 rows each.
export fn zarrow_open_view_stream(reader: *zarrow.Reader, column: usize, stream: *zarrow.arrow.Stream) c_int {
    const fields = [_]usize{column};
    var records = zarrow.RecordBatchReader.init(std.heap.page_allocator, reader, .{ .fields = &fields, .view_fields = &fields, .max_rows = 700 }) catch return 1;
    stream.* = zarrow.arrow.exportRecordStream(records) catch {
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
    reader: zarrow.Reader,
    inner: zarrow.arrow.Stream,
};

/// The file backend for a single-threaded process; positional reads need no task pool.
var single_threaded: std.Io.Threaded = .init_single_threaded;

/// Opens the Parquet file at `path` by positional reads and exports the
/// batches of the top-level fields `fields` as a stream of struct arrays, in
/// row group order. Releasing the stream closes the file. Arrays returned by
/// the stream stay valid after the stream is released.
export fn zarrow_open_file_stream(path: [*:0]const u8, fields: [*]const usize, count: usize, stream: *zarrow.arrow.Stream) c_int {
    stream.* = openFileStream(std.mem.span(path), fields[0..count]) catch return 1;
    return 0;
}

fn openFileStream(path: []const u8, fields: []const usize) !zarrow.arrow.Stream {
    const allocator = std.heap.page_allocator;
    const io = single_threaded.io();
    const owned = try allocator.create(FileStream);
    errdefer allocator.destroy(owned);
    owned.allocator = allocator;
    owned.file = try std.Io.Dir.cwd().openFile(io, path, .{});
    errdefer owned.file.close(io);
    owned.reader = try zarrow.openFile(allocator, io, owned.file, .{});
    errdefer owned.reader.deinit();
    var records = try zarrow.RecordBatchReader.init(allocator, &owned.reader, .{ .fields = fields });
    errdefer records.deinit();
    owned.inner = try zarrow.arrow.exportRecordStream(records);
    return .{ .get_schema = fileSchema, .get_next = fileNext, .get_last_error = fileError, .release = releaseFileStream, .private_data = owned };
}

fn fileOwner(stream: *zarrow.arrow.Stream) *FileStream {
    return @ptrCast(@alignCast(stream.private_data.?));
}

fn fileSchema(stream: *zarrow.arrow.Stream, schema: *zarrow.arrow.Schema) callconv(.c) c_int {
    return fileOwner(stream).inner.get_schema.?(&fileOwner(stream).inner, schema);
}

fn fileNext(stream: *zarrow.arrow.Stream, array: *zarrow.arrow.Array) callconv(.c) c_int {
    return fileOwner(stream).inner.get_next.?(&fileOwner(stream).inner, array);
}

fn fileError(stream: *zarrow.arrow.Stream) callconv(.c) ?[*:0]const u8 {
    return fileOwner(stream).inner.get_last_error.?(&fileOwner(stream).inner);
}

fn releaseFileStream(stream: *zarrow.arrow.Stream) callconv(.c) void {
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

export fn zarrow_read_group(reader: *zarrow.Reader, group: usize, array: *zarrow.arrow.Array, schema: *zarrow.arrow.Schema) c_int {
    const result = zarrow.readRowGroup(std.heap.page_allocator, reader, group) catch |err| {
        std.debug.print("record export: {s}\n", .{@errorName(err)});
        return 1;
    };
    array.* = result.array;
    schema.* = result.schema;
    return 0;
}

export fn zarrow_read_columns(reader: *zarrow.Reader, group: usize, columns: [*]const usize, length: usize, array: *zarrow.arrow.Array, schema: *zarrow.arrow.Schema) c_int {
    const result = zarrow.readRowGroupColumns(std.heap.page_allocator, reader, group, columns[0..length]) catch return 1;
    array.* = result.array;
    schema.* = result.schema;
    return 0;
}

export fn zarrow_write_array(array: *const zarrow.arrow.Array, schema: *const zarrow.arrow.Schema, destination: [*]u8, capacity: usize, written: *usize) c_int {
    written.* = 0;
    const allocator = std.heap.page_allocator;
    var batch = zarrow.arrow.importArray(allocator, array, schema) catch return 1;
    defer batch.deinit(allocator);
    var sink = std.Io.Writer.fixed(destination[0..capacity]);
    const fields = [_]zarrow.writer.Field{.{ .name = "value", .physical_type = batch.physical_type, .type_length = batch.type_length }};
    var writer = zarrow.writer.Writer.init(allocator, &sink, &fields, .{}) catch return 2;
    defer writer.deinit();
    writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = batch.valueCount() }}) catch return 3;
    writer.finish() catch return 4;
    written.* = sink.buffered().len;
    return 0;
}
