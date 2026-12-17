//! A C library around the Arrow C Data interface, by which the Python checks hand arrays to zparq
//! and take arrays and streams from it.
//!
//! A function returns 0, or a number that says at which of its steps it failed. An open reader
//! borrows its bytes, and a stream or an array of it must be released before the reader is
//! closed. A stream of a file owns the file, and its arrays stay valid without it.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("support.zig");

const Array = zparq.arrow.Array;
const RecordOptions = zparq.RecordBatchReaderOptions;
const Schema = zparq.arrow.Schema;
const Stream = zparq.arrow.Stream;

const gpa = std.heap.page_allocator;
const batch_rows = 700;

var single_threaded: std.Io.Threaded = .init_single_threaded;

export fn zparq_open_reader(bytes: [*]const u8, length: usize) ?*zparq.Reader {
    const reader = gpa.create(zparq.Reader) catch return null;
    reader.* = zparq.openBuffer(gpa, bytes[0..length], .{}) catch {
        gpa.destroy(reader);
        return null;
    };
    return reader;
}

export fn zparq_close_reader(reader: *zparq.Reader) void {
    reader.deinit();
    gpa.destroy(reader);
}

export fn zparq_read_group(reader: *zparq.Reader, group: usize, array: *Array, schema: *Schema) c_int {
    return hand(zparq.readRowGroup(gpa, reader, group), array, schema);
}

export fn zparq_read_columns(reader: *zparq.Reader, group: usize, fields: [*]const usize, count: usize, array: *Array, schema: *Schema) c_int {
    return hand(zparq.readRowGroupFields(gpa, reader, group, fields[0..count]), array, schema);
}

export fn zparq_roundtrip(array: *const Array, schema: *const Schema, array_out: *Array, schema_out: *Schema) c_int {
    var batch = zparq.arrow.importArray(gpa, array, schema) catch return 1;
    defer batch.deinit(gpa);
    return hand(zparq.arrow.exportBatch(gpa, &batch, "value"), array_out, schema_out);
}

fn hand(read: anytype, array: *Array, schema: *Schema) c_int {
    const both = read catch |err| {
        std.debug.print("zparq: {t}\n", .{err});
        return 2;
    };
    array.* = both.array;
    schema.* = both.schema;
    return 0;
}

export fn zparq_open_stream(reader: *zparq.Reader, field: usize, stream: *Stream) c_int {
    return openStream(reader, stream, .{ .fields = &.{field}, .row_groups = &.{0}, .max_rows = 3 });
}

export fn zparq_open_dictionary_stream(reader: *zparq.Reader, field: usize, stream: *Stream) c_int {
    return openStream(reader, stream, .{ .fields = &.{field}, .dictionary_fields = &.{field}, .max_rows = batch_rows });
}

export fn zparq_open_view_stream(reader: *zparq.Reader, field: usize, stream: *Stream) c_int {
    return openStream(reader, stream, .{ .fields = &.{field}, .view_fields = &.{field}, .max_rows = batch_rows });
}

export fn zparq_open_large_stream(reader: *zparq.Reader, field: usize, stream: *Stream) c_int {
    return openStream(reader, stream, .{ .fields = &.{field}, .large_offsets = true, .max_rows = batch_rows });
}

fn openStream(reader: *zparq.Reader, stream: *Stream, options: RecordOptions) c_int {
    const records = zparq.RecordBatchReader.init(gpa, reader, options) catch return 1;
    stream.* = support.streamOf(records) catch return 2;
    return 0;
}

export fn zparq_open_file_stream(path: [*:0]const u8, fields: [*]const usize, count: usize, stream: *Stream) c_int {
    stream.* = FileStream.open(std.mem.span(path), .{ .fields = fields[0..count] }) catch return 1;
    return 0;
}

export fn zparq_open_file_rows(path: [*:0]const u8, rows: usize, stream: *Stream) ?[*:0]const u8 {
    stream.* = FileStream.open(std.mem.span(path), .{ .max_rows = rows }) catch |err| return @errorName(err);
    return null;
}

const FileStream = struct {
    file: std.Io.File,
    reader: zparq.Reader,
    records: Stream,

    fn open(path: []const u8, options: RecordOptions) !Stream {
        const io = single_threaded.io();
        const owner = try gpa.create(FileStream);
        errdefer gpa.destroy(owner);
        owner.file = try std.Io.Dir.cwd().openFile(io, path, .{});
        errdefer owner.file.close(io);
        owner.reader = try zparq.openFile(gpa, io, owner.file, .{});
        errdefer owner.reader.deinit();
        owner.records = try support.streamOf(try zparq.RecordBatchReader.init(gpa, &owner.reader, options));
        return .{ .get_schema = getSchema, .get_next = getNext, .get_last_error = getLastError, .release = release, .private_data = owner };
    }

    fn of(stream: *Stream) *FileStream {
        return @ptrCast(@alignCast(stream.private_data.?));
    }

    fn getSchema(stream: *Stream, schema: *Schema) callconv(.c) c_int {
        const records = &of(stream).records;
        return records.get_schema.?(records, schema);
    }

    fn getNext(stream: *Stream, array: *Array) callconv(.c) c_int {
        const records = &of(stream).records;
        return records.get_next.?(records, array);
    }

    fn getLastError(stream: *Stream) callconv(.c) ?[*:0]const u8 {
        const records = &of(stream).records;
        return records.get_last_error.?(records);
    }

    fn release(stream: *Stream) callconv(.c) void {
        const owner = of(stream);
        owner.records.release.?(&owner.records);
        owner.reader.deinit();
        owner.file.close(single_threaded.io());
        gpa.destroy(owner);
        stream.release = null;
        stream.private_data = null;
    }
};

export fn zparq_write_records(array: *const Array, schema: *const Schema, destination: [*]u8, capacity: usize, written: *usize) c_int {
    written.* = 0;
    var sink: std.Io.Writer = .fixed(destination[0..capacity]);
    var writer = zparq.writer.RecordWriter.init(gpa, &sink, schema, .{}) catch return 2;
    defer writer.deinit();
    writer.writeArray(array) catch return 3;
    writer.finish() catch return 4;
    written.* = sink.buffered().len;
    return 0;
}

export fn zparq_write_array(array: *const Array, schema: *const Schema, destination: [*]u8, capacity: usize, written: *usize) c_int {
    written.* = 0;
    var batch = zparq.arrow.importArray(gpa, array, schema) catch return 1;
    defer batch.deinit(gpa);
    var sink: std.Io.Writer = .fixed(destination[0..capacity]);
    var writer = zparq.writer.Writer.init(gpa, &sink, &.{.{ .name = "value", .physical_type = batch.physical_type, .type_length = batch.type_length }}, .{}) catch return 2;
    defer writer.deinit();
    writer.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = batch.valueCount() }}) catch return 3;
    writer.finish() catch return 4;
    written.* = sink.buffered().len;
    return 0;
}
