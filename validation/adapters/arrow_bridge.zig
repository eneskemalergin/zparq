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
