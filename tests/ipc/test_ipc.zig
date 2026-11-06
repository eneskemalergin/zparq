//! Arrow IPC streams: writing record batches, reading them back, and refusing
//! damaged input through the public API.

const std = @import("std");
const zarrow = @import("zarrow");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

/// Writes every batch of a fixture's record stream as an uncompressed IPC stream.
fn fixtureIpc(allocator: std.mem.Allocator, bytes: []const u8, options: zarrow.RecordBatchReaderOptions) ![]u8 {
    return fixtureIpcWith(allocator, bytes, options, .{});
}

/// Writes every batch of a fixture's record stream as an IPC stream with `writer_options`.
fn fixtureIpcWith(allocator: std.mem.Allocator, bytes: []const u8, options: zarrow.RecordBatchReaderOptions, writer_options: zarrow.ipc.WriterOptions) ![]u8 {
    var reader = try zarrow.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var records = try zarrow.RecordBatchReader.init(allocator, &reader, options);
    var stream = zarrow.arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamIpc(allocator, &stream, writer_options);
}

/// Writes an Arrow C stream as an IPC stream and returns its bytes, owned by the caller.
fn streamIpc(allocator: std.mem.Allocator, stream: *zarrow.arrow.Stream, writer_options: zarrow.ipc.WriterOptions) ![]u8 {
    var schema: zarrow.arrow.Schema = .{};
    if (stream.get_schema.?(stream, &schema) != 0) return error.OutOfMemory;
    defer schema.release.?(&schema);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = try zarrow.ipc.StreamWriter.init(allocator, &output.writer, &schema, writer_options);
    defer writer.deinit();
    try writer.writeStream(stream);
    try writer.finish();
    return allocator.dupe(u8, output.written());
}

/// Writes an Arrow C stream as an IPC file and returns its bytes, owned by the caller.
fn streamFile(allocator: std.mem.Allocator, stream: *zarrow.arrow.Stream, writer_options: zarrow.ipc.WriterOptions) ![]u8 {
    var schema: zarrow.arrow.Schema = .{};
    if (stream.get_schema.?(stream, &schema) != 0) return error.OutOfMemory;
    defer schema.release.?(&schema);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = try zarrow.ipc.FileWriter.init(allocator, &output.writer, &schema, writer_options);
    defer writer.deinit();
    try writer.writeStream(stream);
    try writer.finish();
    return allocator.dupe(u8, output.written());
}

/// Writes every batch of a fixture's record stream as an IPC file with `writer_options`.
fn fixtureFile(allocator: std.mem.Allocator, bytes: []const u8, options: zarrow.RecordBatchReaderOptions, writer_options: zarrow.ipc.WriterOptions) ![]u8 {
    var reader = try zarrow.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var records = try zarrow.RecordBatchReader.init(allocator, &reader, options);
    var stream = zarrow.arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamFile(allocator, &stream, writer_options);
}

/// Reads an IPC file held in `bytes` and writes its batches as an uncompressed IPC stream.
fn rewriteFile(allocator: std.mem.Allocator, bytes: []const u8) ![]u8 {
    var reader = try zarrow.ipc.FileReader.openBuffer(allocator, bytes, .{});
    var stream = zarrow.ipc.exportFileStream(reader) catch |err| {
        reader.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamIpc(allocator, &stream, .{});
}

/// Reads every array of an IPC file and returns the rows it holds.
fn readFileRows(allocator: std.mem.Allocator, bytes: []const u8) !usize {
    var reader = try zarrow.ipc.FileReader.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var rows: usize = 0;
    while (try reader.nextArray()) |next| {
        var array = next;
        defer array.release.?(&array);
        rows += @intCast(array.length);
    }
    return rows;
}

/// Reads every array of an IPC stream and returns the rows it holds.
fn readRows(allocator: std.mem.Allocator, bytes: []const u8) !usize {
    var source = std.Io.Reader.fixed(bytes);
    var reader = try zarrow.ipc.StreamReader.init(allocator, &source, .{});
    var stream = zarrow.ipc.exportStream(reader) catch |err| {
        reader.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    var rows: usize = 0;
    while (true) {
        var array: zarrow.arrow.Array = .{};
        if (stream.get_next.?(&stream, &array) != 0) return error.StreamFailed;
        const release = array.release orelse break;
        defer release(&array);
        rows += @intCast(array.length);
    }
    return rows;
}

/// Reads an IPC stream and writes it again, uncompressed, with the reader's
/// arrays. The result is the stream's logical content in the writer's layout.
fn rewriteIpc(allocator: std.mem.Allocator, bytes: []const u8) ![]u8 {
    var source = std.Io.Reader.fixed(bytes);
    var reader = try zarrow.ipc.StreamReader.init(allocator, &source, .{});
    var stream = zarrow.ipc.exportStream(reader) catch |err| {
        reader.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamIpc(allocator, &stream, .{});
}

test "[property] - [Arrow IPC]: a stream read back writes the same bytes, compressed or not" {
    const cases = [_]struct { bytes: []const u8, options: zarrow.RecordBatchReaderOptions }{
        .{ .bytes = support.fixtures.flat_plain, .options = .{} },
        .{ .bytes = support.fixtures.nested, .options = .{} },
        .{ .bytes = support.fixtures.logical_types, .options = .{} },
        .{ .bytes = support.fixtures.nested_strings, .options = .{} },
        .{ .bytes = support.fixtures.dictionary_fallback, .options = .{ .dictionary_fields = &.{0} } },
        .{ .bytes = support.fixtures.dictionary_fallback, .options = .{ .view_fields = &.{1} } },
    };
    const codecs = [_]?zarrow.ipc.Codec{ null, .zstd, .lz4_frame };
    for (cases) |case| {
        const plain = try fixtureIpc(gpa, case.bytes, case.options);
        defer gpa.free(plain);
        const again = try rewriteIpc(gpa, plain);
        defer gpa.free(again);
        try std.testing.expectEqualSlices(u8, plain, again);
        for (codecs) |codec| {
            const compressed = try fixtureIpcWith(gpa, case.bytes, case.options, .{ .compression = codec });
            defer gpa.free(compressed);
            const decoded = try rewriteIpc(gpa, compressed);
            defer gpa.free(decoded);
            try std.testing.expectEqualSlices(u8, plain, decoded);
        }
    }
}

test "[property] - [Arrow IPC file]: a file reads back to the same stream, compressed or not" {
    // A file holds one dictionary per field, so the dictionary case reads one
    // row group: one batch and one dictionary.
    const cases = [_]struct { bytes: []const u8, options: zarrow.RecordBatchReaderOptions }{
        .{ .bytes = support.fixtures.flat_plain, .options = .{} },
        .{ .bytes = support.fixtures.nested, .options = .{} },
        .{ .bytes = support.fixtures.dictionary_fallback, .options = .{ .dictionary_fields = &.{0}, .row_groups = &.{0} } },
    };
    const codecs = [_]?zarrow.ipc.Codec{ null, .zstd, .lz4_frame };
    for (cases) |case| {
        const plain = try fixtureIpc(gpa, case.bytes, case.options);
        defer gpa.free(plain);
        for (codecs) |codec| {
            const file = try fixtureFile(gpa, case.bytes, case.options, .{ .compression = codec });
            defer gpa.free(file);
            const stream = try rewriteFile(gpa, file);
            defer gpa.free(stream);
            try std.testing.expectEqualSlices(u8, plain, stream);
        }
    }
}

/// The nested fixture as an IPC file, and where its footer begins: the file
/// ends with the footer, its 4-byte length, and the 6-byte magic.
fn nestedFileFooter() !struct { file: []u8, footer: usize } {
    const file = try fixtureFile(gpa, support.fixtures.nested, .{}, .{});
    const footer_len = std.mem.readInt(u32, file[file.len - 10 ..][0..4], .little);
    return .{ .file = file, .footer = file.len - 10 - footer_len };
}

/// Flips each byte of `file[start..end]` in turn and reads the file.
fn damageFile(file: []const u8, start: usize, end: usize) !void {
    const damaged = try gpa.dupe(u8, file);
    defer gpa.free(damaged);
    for (start..end) |offset| {
        damaged[offset] ^= 0x5a;
        _ = readFileRows(gpa, damaged) catch {};
        damaged[offset] = file[offset];
    }
}

test "[failure] - [Arrow IPC file]: every damaged byte of its messages is read or refused without a crash" {
    const nested = try nestedFileFooter();
    defer gpa.free(nested.file);
    try damageFile(nested.file, 0, nested.footer);
}

test "[failure] - [Arrow IPC file]: every damaged byte of its footer is read or refused without a crash" {
    const nested = try nestedFileFooter();
    defer gpa.free(nested.file);
    try damageFile(nested.file, nested.footer, nested.file.len);
}

test "[failure] - [Arrow IPC file]: every truncation is read or refused without a crash" {
    const file = try fixtureFile(gpa, support.fixtures.nested, .{}, .{});
    defer gpa.free(file);
    for (0..file.len) |length| {
        _ = readFileRows(gpa, file[0..length]) catch {};
    }
    try std.testing.expectEqual(@as(usize, 0), readFileRows(gpa, file[0..0]) catch 0);
}

test "[failure] - [Arrow IPC]: a compressed body whose decoded size passes the limit is refused" {
    const bytes = try fixtureIpcWith(gpa, support.fixtures.nested, .{}, .{ .compression = .zstd });
    defer gpa.free(bytes);
    var source = std.Io.Reader.fixed(bytes);
    var reader = try zarrow.ipc.StreamReader.init(gpa, &source, .{ .max_body_bytes = 64 });
    defer reader.deinit();
    try std.testing.expectError(error.BodyTooLarge, reader.nextArray());
}

/// Writes one struct array of four columns (int32, utf8, list of int32, bool) as
/// a one-batch IPC stream. With `sliced`, each column is a view into longer
/// buffers at a nonzero offset: an unaligned validity and bit offset, a rebased
/// offsets buffer, and a list whose child starts past zero. Otherwise the same
/// logical values are stored unsliced at offset zero.
fn columnsIpc(sliced: bool) ![]u8 {
    const int_values: []const i32 = if (sliced) &.{ 10, 11, 12, 13, 14, 15 } else &.{ 12, 13, 14 };
    const int_validity: []const u8 = if (sliced) &.{0x2d} else &.{0x03};
    const int_offset: i64 = if (sliced) 2 else 0;
    const int_nulls: i64 = if (sliced) -1 else 1;
    const text_offsets: []const i32 = if (sliced) &.{ 0, 1, 3, 3, 7, 8 } else &.{ 0, 2, 2, 6 };
    const text: []const u8 = if (sliced) "abbdddde" else "bbdddd";
    const text_offset: i64 = if (sliced) 1 else 0;
    const list_offsets: []const i32 = if (sliced) &.{ 0, 2, 2, 5, 7 } else &.{ 0, 0, 3, 5 };
    const list_items: []const i32 = if (sliced) &.{ 1, 2, 3, 4, 5, 6, 7 } else &.{ 3, 4, 5, 6, 7 };
    const list_offset: i64 = if (sliced) 1 else 0;
    const flag_bits: []const u8 = if (sliced) &.{0x2d} else &.{0x05};
    const flag_offset: i64 = if (sliced) 3 else 0;

    var int_buffers = [2]?*const anyopaque{ int_validity.ptr, int_values.ptr };
    var int_array: zarrow.arrow.Array = .{ .length = 3, .null_count = int_nulls, .offset = int_offset, .n_buffers = 2, .buffers = &int_buffers };
    var text_buffers = [3]?*const anyopaque{ null, text_offsets.ptr, text.ptr };
    var text_array: zarrow.arrow.Array = .{ .length = 3, .null_count = 0, .offset = text_offset, .n_buffers = 3, .buffers = &text_buffers };
    var item_buffers = [2]?*const anyopaque{ null, list_items.ptr };
    var item_array: zarrow.arrow.Array = .{ .length = @intCast(list_items.len), .null_count = 0, .n_buffers = 2, .buffers = &item_buffers };
    var list_buffers = [2]?*const anyopaque{ null, list_offsets.ptr };
    var list_children = [1]*zarrow.arrow.Array{&item_array};
    var list_array: zarrow.arrow.Array = .{ .length = 3, .null_count = 0, .offset = list_offset, .n_buffers = 2, .buffers = &list_buffers, .n_children = 1, .children = &list_children };
    var bool_buffers = [2]?*const anyopaque{ null, flag_bits.ptr };
    var bool_array: zarrow.arrow.Array = .{ .length = 3, .null_count = 0, .offset = flag_offset, .n_buffers = 2, .buffers = &bool_buffers };

    var root_buffers = [1]?*const anyopaque{null};
    var root_children = [4]*zarrow.arrow.Array{ &int_array, &text_array, &list_array, &bool_array };
    const root_array: zarrow.arrow.Array = .{ .length = 3, .n_buffers = 1, .buffers = &root_buffers, .n_children = 4, .children = &root_children };

    var item_schema: zarrow.arrow.Schema = .{ .format = "i", .name = "item", .flags = 2 };
    var list_schema_children = [1]*zarrow.arrow.Schema{&item_schema};
    var list_schema: zarrow.arrow.Schema = .{ .format = "+l", .name = "c", .flags = 2, .n_children = 1, .children = &list_schema_children };
    var int_schema: zarrow.arrow.Schema = .{ .format = "i", .name = "a", .flags = 2 };
    var text_schema: zarrow.arrow.Schema = .{ .format = "u", .name = "b", .flags = 2 };
    var bool_schema: zarrow.arrow.Schema = .{ .format = "b", .name = "d", .flags = 2 };
    var schema_children = [4]*zarrow.arrow.Schema{ &int_schema, &text_schema, &list_schema, &bool_schema };
    const root_schema: zarrow.arrow.Schema = .{ .format = "+s", .n_children = 4, .children = &schema_children };

    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zarrow.ipc.StreamWriter.init(gpa, &output.writer, &root_schema, .{});
    defer writer.deinit();
    try writer.writeArray(&root_array);
    try writer.finish();
    return gpa.dupe(u8, output.written());
}

test "[property] - [Arrow IPC]: sliced and unaligned inputs write the bytes of their materialized values" {
    const sliced = try columnsIpc(true);
    defer gpa.free(sliced);
    const materialized = try columnsIpc(false);
    defer gpa.free(materialized);
    try std.testing.expectEqualSlices(u8, materialized, sliced);
    try std.testing.expectEqual(@as(usize, 3), try readRows(gpa, sliced));
}

test "[edge] - [Arrow IPC]: a stream with no batches reads as an empty stream" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    const records = try zarrow.RecordBatchReader.init(gpa, &reader, .{ .row_groups = &.{} });
    var stream = try zarrow.arrow.exportRecordStream(records);
    defer stream.release.?(&stream);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var schema: zarrow.arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.release.?(&schema);
    var writer = try zarrow.ipc.StreamWriter.init(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.finish();
    try std.testing.expectEqual(@as(usize, 0), try readRows(gpa, output.written()));
}

test "[failure] - [Arrow IPC]: every damaged byte is read or refused without a crash" {
    const bytes = try fixtureIpc(gpa, support.fixtures.nested, .{});
    defer gpa.free(bytes);
    const damaged = try gpa.dupe(u8, bytes);
    defer gpa.free(damaged);
    for (0..bytes.len) |offset| {
        damaged[offset] ^= 0x5a;
        _ = readRows(gpa, damaged) catch {};
        damaged[offset] = bytes[offset];
    }
}

test "[failure] - [Arrow IPC]: every truncation is read or refused without a crash" {
    const bytes = try fixtureIpc(gpa, support.fixtures.nested, .{});
    defer gpa.free(bytes);
    for (0..bytes.len) |length| {
        _ = readRows(gpa, bytes[0..length]) catch {};
    }
}

test "[failure] - [Arrow IPC]: a body over the reader's limit is refused before it is read" {
    const bytes = try fixtureIpc(gpa, support.fixtures.flat_plain, .{});
    defer gpa.free(bytes);
    var source = std.Io.Reader.fixed(bytes);
    var reader = try zarrow.ipc.StreamReader.init(gpa, &source, .{ .max_body_bytes = 1 });
    defer reader.deinit();
    try std.testing.expectError(error.BodyTooLarge, reader.nextArray());
}

test "[failure] - [Arrow IPC]: a stream without the continuation marker is refused" {
    const bytes = try fixtureIpc(gpa, support.fixtures.flat_plain, .{});
    defer gpa.free(bytes);
    const legacy = bytes[4..];
    var source = std.Io.Reader.fixed(legacy);
    try std.testing.expectError(error.InvalidStream, zarrow.ipc.StreamReader.init(gpa, &source, .{}));
}

test "[failure] - [Arrow IPC]: an allocation failure at any point leaks nothing" {
    // Three row groups give three batches, each with a dictionary batch for the
    // string field. The dictionary output's own failures, over a larger
    // fixture, are in the dictionary suite.
    const options: zarrow.RecordBatchReaderOptions = .{ .dictionary_fields = &.{1} };
    var counted: std.heap.DebugAllocator(.{}) = .init;
    var counting = std.testing.FailingAllocator.init(counted.allocator(), .{});
    const bytes = try fixtureIpc(counting.allocator(), support.fixtures.dictionary_v2, options);
    counting.allocator().free(bytes);
    try std.testing.expect(counted.deinit() != .leak);
    for (0..counting.allocations) |index| {
        var debug: std.heap.DebugAllocator(.{}) = .init;
        var induced = std.testing.FailingAllocator.init(debug.allocator(), .{ .fail_index = index });
        if (fixtureIpc(induced.allocator(), support.fixtures.dictionary_v2, options)) |written| {
            induced.allocator().free(written);
        } else |err| switch (err) {
            // The output sink is an `Allocating` writer, which reports its own failure as WriteFailed.
            error.OutOfMemory, error.WriteFailed => {},
            else => return err,
        }
        try std.testing.expect(debug.deinit() != .leak);
    }
}

/// The first batch of `dictionary_fallback` with its string fields as
/// dictionaries, written `times` times to one IPC file. Caller frees.
fn repeatedDictionaryFile(allocator: std.mem.Allocator, times: usize) ![]u8 {
    var reader = try zarrow.openBuffer(allocator, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    var records = try zarrow.RecordBatchReader.init(allocator, &reader, .{ .dictionary_fields = &.{ 0, 1 } });
    defer records.deinit();
    var schema = try records.arrowSchema();
    defer schema.release.?(&schema);
    var array = (try records.nextArray()).?;
    defer array.release.?(&array);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = try zarrow.ipc.FileWriter.init(allocator, &output.writer, &schema, .{});
    defer writer.deinit();
    for (0..times) |_| try writer.writeArray(&array);
    try writer.finish();
    return allocator.dupe(u8, output.written());
}

test "[edge] - [Arrow IPC file]: batches that repeat a dictionary write it once" {
    const once = try repeatedDictionaryFile(gpa, 1);
    defer gpa.free(once);
    const twice = try repeatedDictionaryFile(gpa, 2);
    defer gpa.free(twice);
    // A url of the first row group: its bytes are in the dictionary batch only.
    const value = "u56132/1";
    try std.testing.expectEqual(std.mem.count(u8, once, value), std.mem.count(u8, twice, value));
    try std.testing.expect(std.mem.count(u8, once, value) > 0);
    try std.testing.expectEqual(2 * try readFileRows(gpa, once), try readFileRows(gpa, twice));
}

test "[failure] - [Arrow IPC file]: a batch whose dictionary differs from an earlier one is refused" {
    // Each row group of the fixture gives a batch with its own dictionary. The
    // file format holds one dictionary per field, and a stream may replace it.
    const options: zarrow.RecordBatchReaderOptions = .{ .dictionary_fields = &.{0} };
    try std.testing.expectError(error.DictionaryReplacement, fixtureFile(gpa, support.fixtures.dictionary_fallback, options, .{}));
    const stream = try fixtureIpc(gpa, support.fixtures.dictionary_fallback, options);
    defer gpa.free(stream);
    try std.testing.expectEqual(@as(usize, 3000), try readRows(gpa, stream));
}
