//! Arrow IPC streams: writing record batches, reading them back, and refusing
//! damaged input through the public API.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

/// Writes every batch of a fixture's record stream as an uncompressed IPC stream.
fn fixtureIpc(allocator: std.mem.Allocator, bytes: []const u8, options: zparq.RecordBatchReaderOptions) ![]u8 {
    return fixtureIpcWith(allocator, bytes, options, .{});
}

/// Writes every batch of a fixture's record stream as an IPC stream with `writer_options`.
fn fixtureIpcWith(allocator: std.mem.Allocator, bytes: []const u8, options: zparq.RecordBatchReaderOptions, writer_options: zparq.ipc.WriterOptions) ![]u8 {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var records = try zparq.RecordBatchReader.init(allocator, &reader, options);
    var stream = zparq.arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamIpc(allocator, &stream, writer_options);
}

/// Writes an Arrow C stream as an IPC stream and returns its bytes, owned by the caller.
fn streamIpc(allocator: std.mem.Allocator, stream: *zparq.arrow.Stream, writer_options: zparq.ipc.WriterOptions) ![]u8 {
    var schema: zparq.arrow.Schema = .{};
    if (stream.get_schema.?(stream, &schema) != 0) return error.OutOfMemory;
    defer schema.release.?(&schema);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = try zparq.ipc.StreamWriter.init(allocator, &output.writer, &schema, writer_options);
    defer writer.deinit();
    try writer.writeStream(stream);
    try writer.finish();
    return allocator.dupe(u8, output.written());
}

/// Writes an Arrow C stream as an IPC file and returns its bytes, owned by the caller.
fn streamFile(allocator: std.mem.Allocator, stream: *zparq.arrow.Stream, writer_options: zparq.ipc.WriterOptions) ![]u8 {
    var schema: zparq.arrow.Schema = .{};
    if (stream.get_schema.?(stream, &schema) != 0) return error.OutOfMemory;
    defer schema.release.?(&schema);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = try zparq.ipc.FileWriter.init(allocator, &output.writer, &schema, writer_options);
    defer writer.deinit();
    try writer.writeStream(stream);
    try writer.finish();
    return allocator.dupe(u8, output.written());
}

/// Writes every batch of a fixture's record stream as an IPC file with `writer_options`.
fn fixtureFile(allocator: std.mem.Allocator, bytes: []const u8, options: zparq.RecordBatchReaderOptions, writer_options: zparq.ipc.WriterOptions) ![]u8 {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var records = try zparq.RecordBatchReader.init(allocator, &reader, options);
    var stream = zparq.arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamFile(allocator, &stream, writer_options);
}

/// Reads an IPC file held in `bytes` and writes its batches as an uncompressed IPC stream.
fn rewriteFile(allocator: std.mem.Allocator, bytes: []const u8) ![]u8 {
    var reader = try zparq.ipc.FileReader.openBuffer(allocator, bytes, .{});
    var stream = zparq.ipc.exportFileStream(reader) catch |err| {
        reader.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamIpc(allocator, &stream, .{});
}

/// Reads every array of an IPC file and returns the rows it holds.
fn readFileRows(allocator: std.mem.Allocator, bytes: []const u8) !usize {
    var reader = try zparq.ipc.FileReader.openBuffer(allocator, bytes, .{});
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
    var reader = try zparq.ipc.StreamReader.init(allocator, &source, .{});
    var stream = zparq.ipc.exportStream(reader) catch |err| {
        reader.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    var rows: usize = 0;
    while (true) {
        var array: zparq.arrow.Array = .{};
        if (stream.get_next.?(&stream, &array) != 0) return error.StreamFailed;
        const release = array.release orelse break;
        defer release(&array);
        rows += @intCast(array.length);
    }
    return rows;
}

/// Reads and releases every array of an IPC stream through the reader alone.
fn readArrays(allocator: std.mem.Allocator, bytes: []const u8) !void {
    var source = std.Io.Reader.fixed(bytes);
    var reader = try zparq.ipc.StreamReader.init(allocator, &source, .{});
    defer reader.deinit();
    while (try reader.nextArray()) |array| {
        var owned = array;
        owned.release.?(&owned);
    }
}

/// Reads an IPC stream and writes it again, uncompressed, with the reader's
/// arrays. The result is the stream's logical content in the writer's layout.
fn rewriteIpc(allocator: std.mem.Allocator, bytes: []const u8) ![]u8 {
    var source = std.Io.Reader.fixed(bytes);
    var reader = try zparq.ipc.StreamReader.init(allocator, &source, .{});
    var stream = zparq.ipc.exportStream(reader) catch |err| {
        reader.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamIpc(allocator, &stream, .{});
}

test "[property] - [Arrow IPC]: a stream read back writes the same bytes, compressed or not" {
    const cases = [_]struct { bytes: []const u8, options: zparq.RecordBatchReaderOptions }{
        .{ .bytes = support.fixtures.flat_plain, .options = .{} },
        .{ .bytes = support.fixtures.nested, .options = .{} },
        .{ .bytes = support.fixtures.logical_types, .options = .{} },
        .{ .bytes = support.fixtures.nested_strings, .options = .{} },
        .{ .bytes = support.fixtures.dictionary_fallback, .options = .{ .dictionary_fields = &.{0} } },
        .{ .bytes = support.fixtures.dictionary_fallback, .options = .{ .view_fields = &.{1} } },
        .{ .bytes = support.fixtures.nested_strings, .options = .{ .large_offsets = true } },
        .{ .bytes = support.fixtures.nested, .options = .{ .large_offsets = true } },
    };
    const codecs = [_]?zparq.ipc.BodyCodec{ null, .zstd, .lz4_frame };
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
    const cases = [_]struct { bytes: []const u8, options: zparq.RecordBatchReaderOptions }{
        .{ .bytes = support.fixtures.flat_plain, .options = .{} },
        .{ .bytes = support.fixtures.nested, .options = .{} },
        .{ .bytes = support.fixtures.dictionary_fallback, .options = .{ .dictionary_fields = &.{0}, .row_groups = &.{0} } },
    };
    const codecs = [_]?zparq.ipc.BodyCodec{ null, .zstd, .lz4_frame };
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

test "[failure] - [Arrow IPC file]: every damaged byte of the first half of its messages is read or refused without a crash" {
    const nested = try nestedFileFooter();
    defer gpa.free(nested.file);
    try damageFile(nested.file, 0, nested.footer / 2);
}

test "[failure] - [Arrow IPC file]: every damaged byte of the second half of its messages is read or refused without a crash" {
    const nested = try nestedFileFooter();
    defer gpa.free(nested.file);
    try damageFile(nested.file, nested.footer / 2, nested.footer);
}

test "[failure] - [Arrow IPC file]: every damaged byte of its footer is read or refused without a crash" {
    const nested = try nestedFileFooter();
    defer gpa.free(nested.file);
    try damageFile(nested.file, nested.footer, nested.file.len);
}

/// The offset of the first record batch's body in an IPC stream or file whose
/// schema message starts at `schema`. Each message is a 4-byte marker, a 4-byte
/// metadata length, and the metadata; the batch's body follows it.
fn firstBatchBody(bytes: []const u8, schema: usize) usize {
    const batch = schema + 8 + std.mem.readInt(u32, bytes[schema + 4 ..][0..4], .little);
    return batch + 8 + std.mem.readInt(u32, bytes[batch + 4 ..][0..4], .little);
}

test "[failure] - [Arrow IPC file]: every proper prefix is refused" {
    const file = try fixtureFile(gpa, support.fixtures.nested, .{}, .{});
    defer gpa.free(file);
    // Every proper prefix lacks the trailing magic and the footer.
    for (0..file.len) |length| {
        _ = readFileRows(gpa, file[0..length]) catch continue;
        std.debug.print("a file prefix of {d} of {d} bytes was read without an error\n", .{ length, file.len });
        return error.TestUnexpectedResult;
    }
    try std.testing.expectError(error.InvalidStream, readFileRows(gpa, file[0..0]));
}

test "[failure] - [Arrow IPC file]: a file whose footer counts a batch its bytes do not hold is refused as truncated" {
    const nested = try nestedFileFooter();
    defer gpa.free(nested.file);
    const cut = firstBatchBody(nested.file, 8) + 1;
    const damaged = try std.mem.concat(gpa, u8, &.{ nested.file[0..cut], nested.file[nested.footer..] });
    defer gpa.free(damaged);
    try std.testing.expectError(error.TruncatedStream, readFileRows(gpa, damaged));
}

test "[failure] - [Arrow IPC]: a compressed body whose decoded size passes the limit is refused" {
    const bytes = try fixtureIpcWith(gpa, support.fixtures.nested, .{}, .{ .compression = .zstd });
    defer gpa.free(bytes);
    var source = std.Io.Reader.fixed(bytes);
    var reader = try zparq.ipc.StreamReader.init(gpa, &source, .{ .max_message_body_bytes = 64 });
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
    var int_array: zparq.arrow.Array = .{ .length = 3, .null_count = int_nulls, .offset = int_offset, .n_buffers = 2, .buffers = &int_buffers };
    var text_buffers = [3]?*const anyopaque{ null, text_offsets.ptr, text.ptr };
    var text_array: zparq.arrow.Array = .{ .length = 3, .null_count = 0, .offset = text_offset, .n_buffers = 3, .buffers = &text_buffers };
    var item_buffers = [2]?*const anyopaque{ null, list_items.ptr };
    var item_array: zparq.arrow.Array = .{ .length = @intCast(list_items.len), .null_count = 0, .n_buffers = 2, .buffers = &item_buffers };
    var list_buffers = [2]?*const anyopaque{ null, list_offsets.ptr };
    var list_children = [1]*zparq.arrow.Array{&item_array};
    var list_array: zparq.arrow.Array = .{ .length = 3, .null_count = 0, .offset = list_offset, .n_buffers = 2, .buffers = &list_buffers, .n_children = 1, .children = &list_children };
    var bool_buffers = [2]?*const anyopaque{ null, flag_bits.ptr };
    var bool_array: zparq.arrow.Array = .{ .length = 3, .null_count = 0, .offset = flag_offset, .n_buffers = 2, .buffers = &bool_buffers };

    var root_buffers = [1]?*const anyopaque{null};
    var root_children = [4]*zparq.arrow.Array{ &int_array, &text_array, &list_array, &bool_array };
    const root_array: zparq.arrow.Array = .{ .length = 3, .n_buffers = 1, .buffers = &root_buffers, .n_children = 4, .children = &root_children };

    var item_schema: zparq.arrow.Schema = .{ .format = "i", .name = "item", .flags = 2 };
    var list_schema_children = [1]*zparq.arrow.Schema{&item_schema};
    var list_schema: zparq.arrow.Schema = .{ .format = "+l", .name = "c", .flags = 2, .n_children = 1, .children = &list_schema_children };
    var int_schema: zparq.arrow.Schema = .{ .format = "i", .name = "a", .flags = 2 };
    var text_schema: zparq.arrow.Schema = .{ .format = "u", .name = "b", .flags = 2 };
    var bool_schema: zparq.arrow.Schema = .{ .format = "b", .name = "d", .flags = 2 };
    var schema_children = [4]*zparq.arrow.Schema{ &int_schema, &text_schema, &list_schema, &bool_schema };
    const root_schema: zparq.arrow.Schema = .{ .format = "+s", .n_children = 4, .children = &schema_children };

    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &root_schema, .{});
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

test "[unit] - [Arrow IPC]: a map's keys-sorted flag reads back as it was written" {
    inline for (.{ @as(i64, 0), @as(i64, 4) }) |sorted| {
        var key: zparq.arrow.Schema = .{ .format = "i", .name = "key" };
        var value: zparq.arrow.Schema = .{ .format = "i", .name = "value", .flags = 2 };
        var entry_children = [2]*zparq.arrow.Schema{ &key, &value };
        var entries: zparq.arrow.Schema = .{ .format = "+s", .name = "entries", .n_children = 2, .children = &entry_children };
        var map_children = [1]*zparq.arrow.Schema{&entries};
        var map: zparq.arrow.Schema = .{ .format = "+m", .name = "m", .flags = 2 | sorted, .n_children = 1, .children = &map_children };
        var root_children = [1]*zparq.arrow.Schema{&map};
        const root: zparq.arrow.Schema = .{ .format = "+s", .n_children = 1, .children = &root_children };

        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &root, .{});
        defer writer.deinit();
        try writer.finish();

        var source = std.Io.Reader.fixed(output.written());
        var reader = try zparq.ipc.StreamReader.init(gpa, &source, .{});
        defer reader.deinit();
        var schema = try reader.arrowSchema();
        defer schema.release.?(&schema);
        try std.testing.expectEqual(sorted, schema.children.?[0].flags & 4);
    }
}

test "[failure] - [Arrow IPC]: null, duration, interval, union, fixed-size list, run-end, and list view fields are refused by name" {
    const formats = [_][:0]const u8{ "n", "tDs", "tDn", "tiM", "tiD", "tin", "+ud:0,1", "+us:0,1", "+w:4", "+r", "+vl", "+vL" };
    for (formats) |format| {
        var child: zparq.arrow.Schema = .{ .format = format.ptr, .name = "value", .flags = 2 };
        var children = [_]*zparq.arrow.Schema{&child};
        const root: zparq.arrow.Schema = .{ .format = "+s", .n_children = 1, .children = &children };
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        try std.testing.expectError(error.UnsupportedType, zparq.ipc.StreamWriter.init(gpa, &output.writer, &root, .{}));
        try std.testing.expectError(error.UnsupportedType, zparq.ipc.FileWriter.init(gpa, &output.writer, &root, .{}));
    }
}

test "[unit] - [Arrow IPC]: decimal256 values read back as they were written" {
    // Rows 7, null, -2, and 2^200 + 5, each 32 bytes little-endian.
    var values: [4][32]u8 = undefined;
    for (&values, [_]i256{ 7, 0, -2, (@as(i256, 1) << 200) + 5 }) |*bytes, value| std.mem.writeInt(i256, bytes, value, .little);
    const validity = [_]u8{0x0d};
    var buffers = [2]?*const anyopaque{ &validity, &values };
    var column: zparq.arrow.Array = .{ .length = 4, .null_count = 1, .n_buffers = 2, .buffers = &buffers };
    var root_buffers = [1]?*const anyopaque{null};
    var root_children = [1]*zparq.arrow.Array{&column};
    const root_array: zparq.arrow.Array = .{ .length = 4, .n_buffers = 1, .buffers = &root_buffers, .n_children = 1, .children = &root_children };
    var child: zparq.arrow.Schema = .{ .format = "d:76,10,256", .name = "amount", .flags = 2 };
    var schema_children = [1]*zparq.arrow.Schema{&child};
    const root_schema: zparq.arrow.Schema = .{ .format = "+s", .n_children = 1, .children = &schema_children };

    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    {
        var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &root_schema, .{});
        defer writer.deinit();
        try writer.writeArray(&root_array);
        try writer.finish();
    }
    var source = std.Io.Reader.fixed(output.written());
    var reader = try zparq.ipc.StreamReader.init(gpa, &source, .{});
    defer reader.deinit();
    var schema = try reader.arrowSchema();
    defer schema.release.?(&schema);
    try std.testing.expectEqualStrings("d:76,10,256", std.mem.span(schema.children.?[0].format.?));
    var array = (try reader.nextArray()).?;
    defer array.release.?(&array);
    const read = array.children.?[0];
    try std.testing.expectEqual(@as(i64, 4), read.length);
    try std.testing.expectEqual(@as(i64, 1), read.null_count);
    const data: [*]const u8 = @ptrCast(read.buffers.?[1].?);
    for (0..4) |row| {
        try std.testing.expectEqual(row != 1, support.validAt(read, row));
        if (row != 1) try std.testing.expectEqualSlices(u8, &values[row], data[row * 32 ..][0..32]);
    }
    try std.testing.expectEqual(@as(?zparq.arrow.Array, null), try reader.nextArray());
}

test "[edge] - [Arrow IPC]: a stream with no batches reads as an empty stream" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    const records = try zparq.RecordBatchReader.init(gpa, &reader, .{ .row_groups = &.{} });
    var stream = try zparq.arrow.exportRecordStream(records);
    defer stream.release.?(&stream);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var schema: zparq.arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.release.?(&schema);
    var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.finish();
    try std.testing.expectEqual(@as(usize, 0), try readRows(gpa, output.written()));
}

/// Flips each byte of `stream[start..end]` in turn and reads the stream.
fn damageStream(stream: []const u8, start: usize, end: usize) !void {
    const damaged = try gpa.dupe(u8, stream);
    defer gpa.free(damaged);
    for (start..end) |offset| {
        damaged[offset] ^= 0x5a;
        _ = readRows(gpa, damaged) catch {};
        damaged[offset] = stream[offset];
    }
}

test "[failure] - [Arrow IPC]: every damaged byte of the first half is read or refused without a crash" {
    const bytes = try fixtureIpc(gpa, support.fixtures.nested, .{});
    defer gpa.free(bytes);
    try damageStream(bytes, 0, bytes.len / 2);
}

test "[failure] - [Arrow IPC]: every damaged byte of the second half is read or refused without a crash" {
    const bytes = try fixtureIpc(gpa, support.fixtures.nested, .{});
    defer gpa.free(bytes);
    try damageStream(bytes, bytes.len / 2, bytes.len);
}

test "[failure] - [Arrow IPC]: every truncation reads a prefix of the stream or is refused" {
    const bytes = try fixtureIpc(gpa, support.fixtures.nested, .{});
    defer gpa.free(bytes);
    // A stream may end at a message boundary, so a prefix can read cleanly. What
    // it reads must be the first batches of the whole stream, written the same way.
    const whole = try rewriteIpc(gpa, bytes);
    defer gpa.free(whole);
    // A continuation marker and a zero metadata length end the stream.
    const end_marker = 8;
    const whole_messages = whole[0 .. whole.len - end_marker];
    for (0..bytes.len) |length| {
        // Most cuts fall inside a message, and the reader alone refuses them; only
        // a prefix it reads to the end is rewritten and compared.
        readArrays(gpa, bytes[0..length]) catch continue;
        const prefix = try rewriteIpc(gpa, bytes[0..length]);
        defer gpa.free(prefix);
        try std.testing.expect(prefix.len >= end_marker);
        try std.testing.expect(std.mem.startsWith(u8, whole_messages, prefix[0 .. prefix.len - end_marker]));
    }
}

/// A reader that delivers `bytes` up to offset `fail_at`, then fails with `ReadFailed`.
const FailingReader = struct {
    bytes: []const u8,
    fail_at: usize,
    offset: usize = 0,
    interface: std.Io.Reader,

    fn init(bytes: []const u8, fail_at: usize, buffer: []u8) FailingReader {
        return .{
            .bytes = bytes,
            .fail_at = fail_at,
            .interface = .{ .vtable = &.{ .stream = stream }, .buffer = buffer, .seek = 0, .end = 0 },
        };
    }

    fn stream(io_r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self: *FailingReader = @alignCast(@fieldParentPtr("interface", io_r));
        if (self.offset == self.fail_at) return error.ReadFailed;
        const n = try w.write(limit.sliceConst(self.bytes[self.offset..self.fail_at]));
        self.offset += n;
        return n;
    }
};

test "[failure] - [Arrow IPC]: a read that fails inside a message is reported as a read failure" {
    const bytes = try fixtureIpc(gpa, support.fixtures.nested, .{});
    defer gpa.free(bytes);
    var buffer: [64]u8 = undefined;
    var source = FailingReader.init(bytes, firstBatchBody(bytes, 0) + 1, &buffer);
    var reader = try zparq.ipc.StreamReader.init(gpa, &source.interface, .{});
    defer reader.deinit();
    try std.testing.expectError(error.ReadFailed, reader.nextArray());
}

test "[failure] - [Arrow IPC]: a stream that ends inside a message is refused as truncated" {
    const bytes = try fixtureIpc(gpa, support.fixtures.nested, .{});
    defer gpa.free(bytes);
    var source = std.Io.Reader.fixed(bytes[0 .. firstBatchBody(bytes, 0) + 1]);
    var reader = try zparq.ipc.StreamReader.init(gpa, &source, .{});
    defer reader.deinit();
    try std.testing.expectError(error.TruncatedStream, reader.nextArray());
}

test "[failure] - [Arrow IPC]: a compressed buffer whose declared length is wrong is refused as an invalid body" {
    const bytes = try fixtureIpcWith(gpa, support.fixtures.pruning, .{}, .{ .compression = .zstd });
    defer gpa.free(bytes);
    // A compressed buffer is its decoded length, as an i64, then a zstd frame. The
    // length must match what the frame decodes to, so one byte more is refused.
    const body = firstBatchBody(bytes, 0);
    const zstd_frame = [_]u8{ 0x28, 0xB5, 0x2F, 0xFD };
    const frame = body + (std.mem.indexOf(u8, bytes[body..], &zstd_frame) orelse return error.TestUnexpectedResult);
    const damaged = try gpa.dupe(u8, bytes);
    defer gpa.free(damaged);
    const declared = std.mem.readInt(i64, bytes[frame - 8 ..][0..8], .little);
    std.mem.writeInt(i64, damaged[frame - 8 ..][0..8], declared + 1, .little);
    var source = std.Io.Reader.fixed(damaged);
    var reader = try zparq.ipc.StreamReader.init(gpa, &source, .{});
    defer reader.deinit();
    try std.testing.expectError(error.InvalidBody, reader.nextArray());
}

test "[failure] - [Arrow IPC]: a body over the reader's limit is refused before it is read" {
    const bytes = try fixtureIpc(gpa, support.fixtures.flat_plain, .{});
    defer gpa.free(bytes);
    var source = std.Io.Reader.fixed(bytes);
    var reader = try zparq.ipc.StreamReader.init(gpa, &source, .{ .max_message_body_bytes = 1 });
    defer reader.deinit();
    try std.testing.expectError(error.BodyTooLarge, reader.nextArray());
}

test "[failure] - [Arrow IPC]: a stream without the continuation marker is refused" {
    const bytes = try fixtureIpc(gpa, support.fixtures.flat_plain, .{});
    defer gpa.free(bytes);
    const legacy = bytes[4..];
    var source = std.Io.Reader.fixed(legacy);
    try std.testing.expectError(error.InvalidStream, zparq.ipc.StreamReader.init(gpa, &source, .{}));
}

test "[failure] - [Arrow IPC]: an allocation failure at any point leaks nothing" {
    // Three row groups give three batches, each with a dictionary batch for the
    // string field. The dictionary output's own failures, over a larger
    // fixture, are in the dictionary suite.
    const options: zparq.RecordBatchReaderOptions = .{ .dictionary_fields = &.{1} };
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

test "[failure] - [Arrow IPC]: an allocation failure while compressing leaks nothing" {
    const options: zparq.RecordBatchReaderOptions = .{};
    for ([_]zparq.ipc.BodyCodec{ .zstd, .lz4_frame }) |codec| {
        const writer_options: zparq.ipc.WriterOptions = .{ .compression = codec };
        var counted: std.heap.DebugAllocator(.{}) = .init;
        var counting = std.testing.FailingAllocator.init(counted.allocator(), .{});
        const bytes = try fixtureIpcWith(counting.allocator(), support.fixtures.flat_plain, options, writer_options);
        counting.allocator().free(bytes);
        try std.testing.expect(counted.deinit() != .leak);
        for (0..counting.allocations) |index| {
            var debug: std.heap.DebugAllocator(.{}) = .init;
            var induced = std.testing.FailingAllocator.init(debug.allocator(), .{ .fail_index = index });
            if (fixtureIpcWith(induced.allocator(), support.fixtures.flat_plain, options, writer_options)) |written| {
                induced.allocator().free(written);
            } else |err| switch (err) {
                error.OutOfMemory, error.WriteFailed => {},
                else => return err,
            }
            try std.testing.expect(debug.deinit() != .leak);
        }
    }
}

/// The first batch of `dictionary_fallback` with its string fields as
/// dictionaries, written `times` times to one IPC file. Caller frees.
fn repeatedDictionaryFile(allocator: std.mem.Allocator, times: usize) ![]u8 {
    var reader = try zparq.openBuffer(allocator, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    var records = try zparq.RecordBatchReader.init(allocator, &reader, .{ .dictionary_fields = &.{ 0, 1 } });
    defer records.deinit();
    var schema = try records.arrowSchema();
    defer schema.release.?(&schema);
    var array = (try records.nextArray()).?;
    defer array.release.?(&array);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = try zparq.ipc.FileWriter.init(allocator, &output.writer, &schema, .{});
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
    const options: zparq.RecordBatchReaderOptions = .{ .dictionary_fields = &.{0} };
    try std.testing.expectError(error.DictionaryReplacement, fixtureFile(gpa, support.fixtures.dictionary_fallback, options, .{}));
    const stream = try fixtureIpc(gpa, support.fixtures.dictionary_fallback, options);
    defer gpa.free(stream);
    try std.testing.expectEqual(@as(usize, 3000), try readRows(gpa, stream));
}

test "[failure] - [Arrow IPC]: a schema whose parsed fields pass the metadata limit is refused" {
    // Each Int32 field costs a few bytes of message and a full field record in
    // memory, so the parsed schema outgrows a limit its message fits.
    const count = 2000;
    var names: [count][8:0]u8 = undefined;
    var children: [count]zparq.arrow.Schema = undefined;
    var child_pointers: [count]*zparq.arrow.Schema = undefined;
    for (&children, &child_pointers, 0..) |*child, *pointer, i| {
        const text = try std.fmt.bufPrint(names[i][0..7], "f{d}", .{i});
        names[i][text.len] = 0;
        child.* = .{ .format = "i", .name = &names[i] };
        pointer.* = child;
    }
    var root: zparq.arrow.Schema = .{ .format = "+s", .n_children = count, .children = &child_pointers };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &root, .{});
    defer writer.deinit();
    try writer.finish();
    const bytes = output.written();

    var source = std.Io.Reader.fixed(bytes);
    var reader = try zparq.ipc.StreamReader.init(gpa, &source, .{});
    reader.deinit();
    var refused = std.Io.Reader.fixed(bytes);
    try std.testing.expectError(error.MetadataTooLarge, zparq.ipc.StreamReader.init(gpa, &refused, .{ .max_message_metadata_bytes = bytes.len }));
}

test "[failure] - [Arrow IPC]: an offsets buffer whose interior leaves the value range is refused" {
    // The base is 1 and the end is 5, but the interior offset is -2^31, which
    // lies below the base and cannot be rebased into an i32.
    const offsets = [_]i32{ 1, std.math.minInt(i32), 5 };
    const data = [_]u8{ 'a', 'b', 'c', 'd', 'e', 'f' };
    const buffers = [_]?*const anyopaque{ null, &offsets, &data };
    var text: zparq.arrow.Schema = .{ .format = "u", .name = "text", .flags = 0 };
    var children = [_]*zparq.arrow.Schema{&text};
    var root: zparq.arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var text_array: zparq.arrow.Array = .{ .length = 2, .n_buffers = 3, .buffers = &buffers };
    var child_arrays = [_]*zparq.arrow.Array{&text_array};
    var root_array: zparq.arrow.Array = .{ .length = 2, .n_buffers = 1, .n_children = 1, .children = &child_arrays };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));
}

test "[failure] - [Arrow IPC]: an offsets buffer that decreases from base zero is refused" {
    // The base is zero, so the offsets are copied as they are. The last one is
    // below the one before it.
    const offsets = [_]i32{ 0, 5, 3 };
    const data = [_]u8{ 'a', 'b', 'c' };
    const buffers = [_]?*const anyopaque{ null, &offsets, &data };
    var text: zparq.arrow.Schema = .{ .format = "u", .name = "text", .flags = 0 };
    var children = [_]*zparq.arrow.Schema{&text};
    var root: zparq.arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var text_array: zparq.arrow.Array = .{ .length = 2, .n_buffers = 3, .buffers = &buffers };
    var child_arrays = [_]*zparq.arrow.Array{&text_array};
    var root_array: zparq.arrow.Array = .{ .length = 2, .n_buffers = 1, .n_children = 1, .children = &child_arrays };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));
}

test "[failure] - [Arrow IPC]: a children pointer that is null while children are counted is refused" {
    var text: zparq.arrow.Schema = .{ .format = "u", .name = "text", .flags = 0 };
    var children = [_]*zparq.arrow.Schema{&text};
    var root: zparq.arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &root, .{});
    defer writer.deinit();
    var root_array: zparq.arrow.Array = .{ .length = 2, .n_children = 1 };
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));

    var counted: zparq.arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1 };
    var no_children: std.Io.Writer.Allocating = .init(gpa);
    defer no_children.deinit();
    try std.testing.expectError(error.InvalidSchema, zparq.ipc.StreamWriter.init(gpa, &no_children.writer, &counted, .{}));
}

test "[failure] - [Arrow IPC]: a child array shorter than what its parent uses is refused" {
    const offsets = [_]i32{ 0, 1, 3 };
    const values = [_]i32{ 7, 8, 9, 10 };
    const list_buffers = [_]?*const anyopaque{ null, &offsets };
    const value_buffers = [_]?*const anyopaque{ null, &values };
    var number: zparq.arrow.Schema = .{ .format = "i", .name = "number", .flags = 0 };
    var element = [_]*zparq.arrow.Schema{&number};
    var list: zparq.arrow.Schema = .{ .format = "+l", .name = "list", .flags = 0, .n_children = 1, .children = &element };
    var children = [_]*zparq.arrow.Schema{ &number, &list };
    const root: zparq.arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 2, .children = &children };
    for ([_][2]i64{ .{ 2, 3 }, .{ 1, 3 }, .{ 2, 2 }, .{ -1, 3 } }, 0..) |lengths, case| {
        var number_array: zparq.arrow.Array = .{ .length = lengths[0], .n_buffers = 2, .buffers = &value_buffers };
        var element_array: zparq.arrow.Array = .{ .length = lengths[1], .n_buffers = 2, .buffers = &value_buffers };
        var elements = [_]*zparq.arrow.Array{&element_array};
        var list_array: zparq.arrow.Array = .{ .length = 2, .n_buffers = 2, .buffers = &list_buffers, .n_children = 1, .children = &elements };
        var arrays = [_]*zparq.arrow.Array{ &number_array, &list_array };
        const table: zparq.arrow.Array = .{ .length = 2, .n_buffers = 1, .n_children = 2, .children = &arrays };
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer: zparq.ipc.StreamWriter = try .init(gpa, &output.writer, &root, .{});
        defer writer.deinit();
        try if (case == 0) writer.writeArray(&table) else std.testing.expectError(error.InvalidArray, writer.writeArray(&table));
    }
}

test "[failure] - [Arrow IPC]: a view array without its sizes buffer is refused" {
    const validity = [_]u8{0x0f};
    var views: [16]u8 = @splat(0);
    std.mem.writeInt(i32, views[0..4], 3, .little);
    @memcpy(views[4..7], "abc");
    const data = [_]u8{ 'a', 'b', 'c', 'd', 'e', 'f' };
    const buffers = [_]?*const anyopaque{ &validity, &views, &data, null };
    var text: zparq.arrow.Schema = .{ .format = "vu", .name = "text", .flags = 2 };
    var children = [_]*zparq.arrow.Schema{&text};
    var root: zparq.arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var text_array: zparq.arrow.Array = .{ .length = 1, .n_buffers = 4, .buffers = &buffers };
    var child_arrays = [_]*zparq.arrow.Array{&text_array};
    var root_array: zparq.arrow.Array = .{ .length = 1, .n_buffers = 1, .n_children = 1, .children = &child_arrays };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));
}

test "[failure] - [Arrow IPC]: a view that names bytes past its data buffer is refused" {
    const validity = [_]u8{0x0f};
    var views: [16]u8 = @splat(0);
    std.mem.writeInt(i32, views[0..4], 18, .little);
    @memcpy(views[4..8], "0123");
    std.mem.writeInt(i32, views[12..16], 4, .little);
    const data = "0123456789abcdefgh";
    const sizes = [_]i64{data.len};
    const buffers = [_]?*const anyopaque{ &validity, &views, data, &sizes };
    var text: zparq.arrow.Schema = .{ .format = "vu", .name = "text", .flags = 2 };
    var children = [_]*zparq.arrow.Schema{&text};
    var root: zparq.arrow.Schema = .{ .format = "+s", .name = "", .flags = 0, .n_children = 1, .children = &children };
    var text_array: zparq.arrow.Array = .{ .length = 1, .n_buffers = 4, .buffers = &buffers };
    var child_arrays = [_]*zparq.arrow.Array{&text_array};
    var root_array: zparq.arrow.Array = .{ .length = 1, .n_buffers = 1, .n_children = 1, .children = &child_arrays };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.ipc.StreamWriter.init(gpa, &output.writer, &root, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&root_array));
}

/// The valid inputs a damage campaign picks from and mutates: a nested file, a flat
/// one, and the flat one with its string field as dictionary and as view arrays.
const IpcSeeds = struct { inputs: []const []const u8 };

const IpcKind = enum { stream, file };

/// The string field of `flat_plain`, the field the dictionary and view seeds export.
const string_field = 5;

fn writeFixture(allocator: std.mem.Allocator, kind: IpcKind, bytes: []const u8, options: zparq.RecordBatchReaderOptions) ![]u8 {
    return switch (kind) {
        .stream => fixtureIpcWith(allocator, bytes, options, .{}),
        .file => fixtureFile(allocator, bytes, options, .{}),
    };
}

fn ipcSeeds(allocator: std.mem.Allocator, kind: IpcKind) !IpcSeeds {
    const nested = try writeFixture(allocator, kind, support.fixtures.nested, .{});
    const flat = try writeFixture(allocator, kind, support.fixtures.flat_plain, .{});
    const dictionary = try writeFixture(allocator, kind, support.fixtures.flat_plain, .{ .dictionary_fields = &.{string_field} });
    const views = try writeFixture(allocator, kind, support.fixtures.flat_plain, .{ .view_fields = &.{string_field} });
    return .{ .inputs = try allocator.dupe([]const u8, &.{ nested, flat, dictionary, views }) };
}

fn damageIpcStream(seeds: IpcSeeds, smith: *std.testing.Smith) anyerror!void {
    const chosen = seeds.inputs[smith.valueRangeLessThan(u32, 0, @intCast(seeds.inputs.len))];
    const damaged = try gpa.dupe(u8, chosen);
    defer gpa.free(damaged);
    for (0..smith.valueRangeAtMost(u8, 0, 4)) |_| {
        damaged[smith.valueRangeLessThan(u32, 0, @intCast(damaged.len))] = smith.value(u8);
    }
    _ = readRows(gpa, damaged) catch {};
}

fn damageIpcFile(seeds: IpcSeeds, smith: *std.testing.Smith) anyerror!void {
    const chosen = seeds.inputs[smith.valueRangeLessThan(u32, 0, @intCast(seeds.inputs.len))];
    const damaged = try gpa.dupe(u8, chosen);
    defer gpa.free(damaged);
    for (0..smith.valueRangeAtMost(u8, 0, 4)) |_| {
        damaged[smith.valueRangeLessThan(u32, 0, @intCast(damaged.len))] = smith.value(u8);
    }
    _ = readFileRows(gpa, damaged) catch {};
}

test "[fuzz] - [Arrow IPC]: damaged streams read rows or a named error without a crash" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const seeds = try ipcSeeds(arena.allocator(), .stream);
    // Each seed must read before it is damaged, so a dictionary or view stream
    // that fails to read fails here rather than passing as a damaged input.
    for (seeds.inputs) |input| _ = try readRows(gpa, input);
    try std.testing.fuzz(seeds, damageIpcStream, .{ .corpus = &.{ "", "\x00\x01\x02", "\xff\x80\x7f\x00" } });
}

test "[fuzz] - [Arrow IPC file]: damaged files read rows or a named error without a crash" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const seeds = try ipcSeeds(arena.allocator(), .file);
    for (seeds.inputs) |input| _ = try readFileRows(gpa, input);
    try std.testing.fuzz(seeds, damageIpcFile, .{ .corpus = &.{ "", "\x00\x01\x02", "\xff\x80\x7f\x00" } });
}
