//! Arrow IPC streams and files through the public API: written from record streams, read back,
//! written again, and damaged.
//!
//! A message is a marker of 4 bytes, the length of its metadata in 4 bytes, the metadata, and its
//! body. A file ends with its footer, the length of that in 4 bytes, and 6 bytes of magic. The
//! tests find the places that they damage by this.

const std = @import("std");
const zparq = @import("zparq");
const cells = @import("cells.zig");
const support = @import("support.zig");

const FileWriter = zparq.ipc.FileWriter;
const Options = zparq.RecordBatchReaderOptions;
const StreamReader = zparq.ipc.StreamReader;
const StreamWriter = zparq.ipc.StreamWriter;
const Typed = support.Typed;
const gpa = std.testing.allocator;

fn fixtureIpc(allocator: std.mem.Allocator, bytes: []const u8, options: Options) ![]u8 {
    return fixtureIpcWith(allocator, bytes, options, .{});
}

fn fixtureIpcWith(allocator: std.mem.Allocator, bytes: []const u8, options: Options, writer_options: zparq.ipc.WriterOptions) ![]u8 {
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

fn streamIpc(allocator: std.mem.Allocator, stream: *zparq.arrow.Stream, writer_options: zparq.ipc.WriterOptions) ![]u8 {
    var schema: zparq.arrow.Schema = .{};
    if (stream.get_schema.?(stream, &schema) != 0) return error.OutOfMemory;
    defer schema.release.?(&schema);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = try StreamWriter.init(allocator, &output.writer, &schema, writer_options);
    defer writer.deinit();
    try writer.writeStream(stream);
    try writer.finish();
    return allocator.dupe(u8, output.written());
}

fn streamFile(allocator: std.mem.Allocator, stream: *zparq.arrow.Stream, writer_options: zparq.ipc.WriterOptions) ![]u8 {
    var schema: zparq.arrow.Schema = .{};
    if (stream.get_schema.?(stream, &schema) != 0) return error.OutOfMemory;
    defer schema.release.?(&schema);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = try FileWriter.init(allocator, &output.writer, &schema, writer_options);
    defer writer.deinit();
    try writer.writeStream(stream);
    try writer.finish();
    return allocator.dupe(u8, output.written());
}

fn fixtureFile(allocator: std.mem.Allocator, bytes: []const u8, options: Options, writer_options: zparq.ipc.WriterOptions) ![]u8 {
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

fn rewriteFile(allocator: std.mem.Allocator, bytes: []const u8) ![]u8 {
    var reader = try zparq.ipc.FileReader.openBuffer(allocator, bytes, .{});
    var stream = zparq.ipc.exportFileStream(reader) catch |err| {
        reader.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamIpc(allocator, &stream, .{});
}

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

fn readRows(allocator: std.mem.Allocator, bytes: []const u8) !usize {
    var source = std.Io.Reader.fixed(bytes);
    var reader = try StreamReader.init(allocator, &source, .{});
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

fn readArrays(allocator: std.mem.Allocator, bytes: []const u8) !void {
    var source = std.Io.Reader.fixed(bytes);
    var reader = try StreamReader.init(allocator, &source, .{});
    defer reader.deinit();
    while (try reader.nextArray()) |array| {
        var owned = array;
        owned.release.?(&owned);
    }
}

fn rewriteIpc(allocator: std.mem.Allocator, bytes: []const u8) ![]u8 {
    var source = std.Io.Reader.fixed(bytes);
    var reader = try StreamReader.init(allocator, &source, .{});
    var stream = zparq.ipc.exportStream(reader) catch |err| {
        reader.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    return streamIpc(allocator, &stream, .{});
}

test "[property] - [Arrow IPC]: a stream read back writes the same bytes, compressed or not" {
    const cases = [_]struct { bytes: []const u8, options: Options }{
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
    const cases = [_]struct { bytes: []const u8, options: Options }{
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

fn nestedFileFooter() !struct { file: []u8, footer: usize } {
    const file = try fixtureFile(gpa, support.fixtures.nested, .{}, .{});
    const footer_len = std.mem.readInt(u32, file[file.len - 10 ..][0..4], .little);
    return .{ .file = file, .footer = file.len - 10 - footer_len };
}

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

fn firstBatchBody(bytes: []const u8, schema: usize) usize {
    const batch = schema + 8 + std.mem.readInt(u32, bytes[schema + 4 ..][0..4], .little);
    return batch + 8 + std.mem.readInt(u32, bytes[batch + 4 ..][0..4], .little);
}

test "[failure] - [Arrow IPC file]: every proper prefix is refused" {
    const file = try fixtureFile(gpa, support.fixtures.nested, .{}, .{});
    defer gpa.free(file);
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
    var reader = try StreamReader.init(gpa, &source, .{ .max_message_body_bytes = 64 });
    defer reader.deinit();
    try std.testing.expectError(error.BodyTooLarge, reader.nextArray());
}

fn tableIpc(arena: std.mem.Allocator, table: *const Typed) ![]const u8 {
    var output: std.Io.Writer.Allocating = .init(arena);
    var writer: StreamWriter = try .init(gpa, &output.writer, &table.schema, .{});
    defer writer.deinit();
    if (table.array.length > 0) try writer.writeArray(&table.array);
    try writer.finish();
    return output.written();
}

test "[property] - [Arrow IPC]: sliced and unaligned inputs write the bytes of their materialized values" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const flags = Typed.nullable;
    const sliced: *Typed = try .table(a, 3, &.{
        try .make(a, "i", "a", 3, &.{ &[_]u8{0b101101}, &[_]i32{ 10, 11, 12, 13, 14, 15 } }, .{ .flags = flags, .nulls = -1, .offset = 2 }),
        try .make(a, "u", "b", 3, &.{ null, &[_]i32{ 0, 1, 3, 3, 7, 8 }, "abbdddde" }, .{ .flags = flags, .offset = 1 }),
        try .make(a, "+l", "c", 3, &.{ null, &[_]i32{ 0, 2, 2, 5, 7 } }, .{ .flags = flags, .offset = 1, .children = &.{try .make(a, "i", "item", 7, &.{ null, &[_]i32{ 1, 2, 3, 4, 5, 6, 7 } }, .{ .flags = flags })} }),
        try .make(a, "b", "d", 3, &.{ null, &[_]u8{0b101101} }, .{ .flags = flags, .offset = 3 }),
    });
    const materialized: *Typed = try .table(a, 3, &.{
        try .make(a, "i", "a", 3, &.{ &[_]u8{0b011}, &[_]i32{ 12, 13, 14 } }, .{ .flags = flags, .nulls = 1 }),
        try .make(a, "u", "b", 3, &.{ null, &[_]i32{ 0, 2, 2, 6 }, "bbdddd" }, .{ .flags = flags }),
        try .make(a, "+l", "c", 3, &.{ null, &[_]i32{ 0, 0, 3, 5 } }, .{ .flags = flags, .children = &.{try .make(a, "i", "item", 5, &.{ null, &[_]i32{ 3, 4, 5, 6, 7 } }, .{ .flags = flags })} }),
        try .make(a, "b", "d", 3, &.{ null, &[_]u8{0b101} }, .{ .flags = flags }),
    });
    const bytes = try tableIpc(a, sliced);
    try std.testing.expectEqualSlices(u8, try tableIpc(a, materialized), bytes);
    try std.testing.expectEqual(3, try readRows(gpa, bytes));
}

fn expectReadBack(arena: std.mem.Allocator, table: *const Typed) !void {
    var source: std.Io.Reader = .fixed(try tableIpc(arena, table));
    var reader: StreamReader = try .init(gpa, &source, .{});
    defer reader.deinit();
    var schema = try reader.arrowSchema();
    defer schema.release.?(&schema);
    try std.testing.expect(cells.isType(&table.schema, &schema));
    try std.testing.expectEqual(table.schema.children.?[0].flags, schema.children.?[0].flags);
    while (try reader.nextArray()) |next| {
        var array = next;
        defer array.release.?(&array);
        try std.testing.expectEqual(table.array.length, array.length);
        try std.testing.expect(cells.countsNulls(&schema, &array));
        try std.testing.expectEqual(null, cells.difference(.of(&table.schema, &table.array, 0), .of(&schema, &array, 0), @intCast(array.length), null));
    }
}

test "[unit] - [Arrow IPC]: a map's keys-sorted flag, decimal256, and the greatest fixed width read back as written" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const keys_sorted = 4;
    for ([_]i64{ 0, keys_sorted }) |sorted| {
        const key: *Typed = try .make(a, "i", "key", 0, &.{}, .{});
        const value: *Typed = try .make(a, "i", "value", 0, &.{}, .{ .flags = Typed.nullable });
        const entries: *Typed = try .make(a, "+s", "entries", 0, &.{}, .{ .children = &.{ key, value } });
        try expectReadBack(a, try .table(a, 0, &.{try .make(a, "+m", "m", 0, &.{}, .{ .flags = Typed.nullable | sorted, .children = &.{entries} })}));
    }
    const amounts = [_]i256{ 7, 0, -2, (@as(i256, 1) << 200) + 5 };
    try expectReadBack(a, try .table(a, 4, &.{try .make(a, "d:76,10,256", "amount", 4, &.{ &[_]u8{0b1101}, &amounts }, .{ .flags = Typed.nullable, .nulls = 1 })}));
    try expectReadBack(a, try .table(a, 0, &.{try .make(a, "w:2147483647", "value", 0, &.{}, .{})}));
}

test "[failure] - [Arrow IPC]: null, duration, interval, union, fixed-size list, run-end, and list view fields are refused by name" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][*:0]const u8{ "n", "tDs", "tDn", "tiM", "tiD", "tin", "+ud:0,1", "+us:0,1", "+w:4", "+r", "+vl", "+vL" }) |format| {
        const table: *Typed = try .table(a, 0, &.{try .make(a, format, "value", 0, &.{}, .{ .flags = Typed.nullable })});
        var output: std.Io.Writer.Allocating = .init(a);
        try std.testing.expectError(error.UnsupportedType, StreamWriter.init(gpa, &output.writer, &table.schema, .{}));
        try std.testing.expectError(error.UnsupportedType, FileWriter.init(gpa, &output.writer, &table.schema, .{}));
    }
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
    var writer = try StreamWriter.init(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.finish();
    try std.testing.expectEqual(@as(usize, 0), try readRows(gpa, output.written()));
}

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
    const whole = try rewriteIpc(gpa, bytes);
    defer gpa.free(whole);
    const end_marker = 8;
    const whole_messages = whole[0 .. whole.len - end_marker];
    for (0..bytes.len) |length| {
        readArrays(gpa, bytes[0..length]) catch continue;
        const prefix = try rewriteIpc(gpa, bytes[0..length]);
        defer gpa.free(prefix);
        try std.testing.expect(prefix.len >= end_marker);
        try std.testing.expect(std.mem.startsWith(u8, whole_messages, prefix[0 .. prefix.len - end_marker]));
    }
}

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
    var reader = try StreamReader.init(gpa, &source.interface, .{});
    defer reader.deinit();
    try std.testing.expectError(error.ReadFailed, reader.nextArray());
}

test "[failure] - [Arrow IPC]: a stream that ends inside a message is refused as truncated" {
    const bytes = try fixtureIpc(gpa, support.fixtures.nested, .{});
    defer gpa.free(bytes);
    var source = std.Io.Reader.fixed(bytes[0 .. firstBatchBody(bytes, 0) + 1]);
    var reader = try StreamReader.init(gpa, &source, .{});
    defer reader.deinit();
    try std.testing.expectError(error.TruncatedStream, reader.nextArray());
}

test "[failure] - [Arrow IPC]: a compressed buffer whose declared length is wrong is refused as an invalid body" {
    const bytes = try fixtureIpcWith(gpa, support.fixtures.pruning, .{}, .{ .compression = .zstd });
    defer gpa.free(bytes);
    const body = firstBatchBody(bytes, 0);
    const zstd_frame = [_]u8{ 0x28, 0xB5, 0x2F, 0xFD };
    const frame = body + (std.mem.indexOf(u8, bytes[body..], &zstd_frame) orelse return error.TestUnexpectedResult);
    const damaged = try gpa.dupe(u8, bytes);
    defer gpa.free(damaged);
    const declared = std.mem.readInt(i64, bytes[frame - 8 ..][0..8], .little);
    std.mem.writeInt(i64, damaged[frame - 8 ..][0..8], declared + 1, .little);
    var source = std.Io.Reader.fixed(damaged);
    var reader = try StreamReader.init(gpa, &source, .{});
    defer reader.deinit();
    try std.testing.expectError(error.InvalidBody, reader.nextArray());
}

test "[failure] - [Arrow IPC]: a body over the reader's limit is refused before it is read" {
    const bytes = try fixtureIpc(gpa, support.fixtures.flat_plain, .{});
    defer gpa.free(bytes);
    var source = std.Io.Reader.fixed(bytes);
    var reader = try StreamReader.init(gpa, &source, .{ .max_message_body_bytes = 1 });
    defer reader.deinit();
    try std.testing.expectError(error.BodyTooLarge, reader.nextArray());
}

test "[failure] - [Arrow IPC]: a stream without the continuation marker is refused" {
    const bytes = try fixtureIpc(gpa, support.fixtures.flat_plain, .{});
    defer gpa.free(bytes);
    const legacy = bytes[4..];
    var source = std.Io.Reader.fixed(legacy);
    try std.testing.expectError(error.InvalidStream, StreamReader.init(gpa, &source, .{}));
}

test "[failure] - [Arrow IPC]: an allocation failure at any point leaks nothing" {
    const options: Options = .{ .dictionary_fields = &.{1} };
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
            error.OutOfMemory, error.WriteFailed => {},
            else => return err,
        }
        try std.testing.expect(debug.deinit() != .leak);
    }
}

test "[failure] - [Arrow IPC]: an allocation failure while compressing leaks nothing" {
    const options: Options = .{};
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
    var writer = try FileWriter.init(allocator, &output.writer, &schema, .{});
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
    const url_of_the_first_group = "u56132/1";
    try std.testing.expectEqual(std.mem.count(u8, once, url_of_the_first_group), std.mem.count(u8, twice, url_of_the_first_group));
    try std.testing.expect(std.mem.count(u8, once, url_of_the_first_group) > 0);
    try std.testing.expectEqual(2 * try readFileRows(gpa, once), try readFileRows(gpa, twice));
}

test "[failure] - [Arrow IPC file]: a batch whose dictionary differs from an earlier one is refused" {
    const options: Options = .{ .dictionary_fields = &.{0} };
    try std.testing.expectError(error.DictionaryReplacement, fixtureFile(gpa, support.fixtures.dictionary_fallback, options, .{}));
    const stream = try fixtureIpc(gpa, support.fixtures.dictionary_fallback, options);
    defer gpa.free(stream);
    try std.testing.expectEqual(@as(usize, 3000), try readRows(gpa, stream));
}

test "[failure] - [Arrow IPC]: a schema whose parsed fields pass the metadata limit is refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var columns: [2000]*Typed = undefined;
    for (&columns, 0..) |*column, i| column.* = try .make(a, "i", (try std.fmt.allocPrintSentinel(a, "f{d}", .{i}, 0)).ptr, 0, &.{}, .{});
    const bytes = try tableIpc(a, try .table(a, 0, &columns));
    var source: std.Io.Reader = .fixed(bytes);
    var reader: StreamReader = try .init(gpa, &source, .{});
    reader.deinit();
    var refused: std.Io.Reader = .fixed(bytes);
    try std.testing.expectError(error.MetadataTooLarge, StreamReader.init(gpa, &refused, .{ .max_message_metadata_bytes = bytes.len }));
}

fn expectRefused(table: *const Typed) !void {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer: StreamWriter = try .init(gpa, &output.writer, &table.schema, .{});
    defer writer.deinit();
    try std.testing.expectError(error.InvalidArray, writer.writeArray(&table.array));
}

test "[failure] - [Arrow IPC]: arrays whose offsets or views leave their buffers are refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][3]i32{ .{ 1, std.math.minInt(i32), 5 }, .{ 0, 5, 3 } }) |offsets| {
        try expectRefused(try .table(a, 2, &.{try .make(a, "u", "text", 2, &.{ null, &offsets, "abcdef" }, .{})}));
    }
    const text: *Typed = try .texts(a, "vu", "text", &.{"0123456789abcdefgh"});
    const table: *Typed = try .table(a, 1, &.{text});
    try expectReadBack(a, table);
    const view: *cells.View = @ptrCast(@alignCast(@constCast(text.array.buffers.?[1].?)));
    view.offset = 4;
    try expectRefused(table);
    view.offset = 0;
    text.array.buffers = &.{ null, view, "0123456789abcdefgh", null };
    try expectRefused(table);
}

test "[failure] - [Arrow IPC]: child arrays that are missing or shorter than what their parent uses are refused" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const values = [_]i32{ 7, 8, 9, 10 };
    const element: *Typed = try .make(a, "i", "element", 3, &.{ null, &values }, .{});
    const number: *Typed = try .make(a, "i", "number", 2, &.{ null, &values }, .{});
    const list: *Typed = try .make(a, "+l", "list", 2, &.{ null, &[_]i32{ 0, 1, 3 } }, .{ .children = &.{element} });
    const table: *Typed = try .table(a, 2, &.{ number, list });
    try expectReadBack(a, table);
    for ([_][2]i64{ .{ 1, 3 }, .{ 2, 2 }, .{ -1, 3 } }) |lengths| {
        number.array.length = lengths[0];
        element.array.length = lengths[1];
        try expectRefused(table);
    }
    table.array.children = null;
    try expectRefused(table);
    table.schema.children = null;
    var output: std.Io.Writer.Allocating = .init(a);
    try std.testing.expectError(error.InvalidSchema, StreamWriter.init(gpa, &output.writer, &table.schema, .{}));
}

const IpcSeeds = struct { inputs: []const []const u8 };

const IpcKind = enum { stream, file };

const string_field = 5;

fn writeFixture(allocator: std.mem.Allocator, kind: IpcKind, bytes: []const u8, options: Options) ![]u8 {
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
