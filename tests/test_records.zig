//! Record batches: the same rows as whole columns, records that cross pages, the limits on a batch
//! and on decoding, the memory that a stream holds, single columns in place of whole fields, and
//! byte arrays as dictionaries and views.
//!
//! A column read whole is what batches are compared with, entry by entry. Some files are built by
//! hand, with pages whose codec asks for a window of 1 MiB, which shows how many windows live at
//! once.

const std = @import("std");
const zparq = @import("zparq");
const cells = @import("cells.zig");
const support = @import("support.zig");

const Arrow = zparq.arrow;
const Options = zparq.RecordBatchReaderOptions;
const RecordBatchReader = zparq.RecordBatchReader;
const Table = support.Table;
const Typed = support.Typed;
const gpa = std.testing.allocator;

const all_fixtures = .{
    support.fixtures.brotli_v1,
    support.fixtures.zstd_v1,
    support.fixtures.zstd_v2,
    support.fixtures.delta_length_byte_array,
    support.fixtures.delta_byte_array,
    support.fixtures.delta_fixed,
    support.fixtures.gzip_v1,
    support.fixtures.gzip_v2,
    support.fixtures.byte_stream_split,
    support.fixtures.flat_plain,
    support.fixtures.dictionary_v2,
    support.fixtures.snappy_v1,
    support.fixtures.snappy_v2,
    support.fixtures.int96,
    support.fixtures.logical_types,
    support.fixtures.plain_crc,
    support.fixtures.nested,
    support.fixtures.nested_strings,
    support.fixtures.null_parents,
};

fn listOffsets(array: *const zparq.arrow.Array) []const i32 {
    return @as([*]const i32, @ptrCast(@alignCast(array.buffers.?[1].?)))[0 .. @as(usize, @intCast(array.length)) + 1];
}

test "[regression] - [records]: required children of a null struct are absent with it" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.null_parents, .{});
    defer reader.deinit();
    var records = try zparq.RecordBatchReader.init(gpa, &reader, .{});
    defer records.deinit();
    var root = (try records.nextArray()).?;
    defer root.release.?(&root);
    const s = root.children.?[0];
    const items = root.children.?[1].children.?[0];
    try std.testing.expectEqualSlices(i32, &.{ 0, 2, 2, 2, 4, 6 }, listOffsets(root.children.?[1]));
    for ([_]*zparq.arrow.Array{ s, items }, [_][]const bool{ &.{ true, false, true, false, true }, &.{ true, false, false, false, false, true } }, [_][3][]const i32{
        .{ &.{ 0, 2, 2, 2, 2, 3 }, &.{ 0, 1, 1, 1, 1, 3 }, &.{ 0, 2, 2, 2, 2, 3 } },
        .{ &.{ 0, 1, 1, 1, 1, 1, 1 }, &.{ 0, 0, 0, 0, 0, 0, 1 }, &.{ 0, 0, 0, 0, 0, 0, 1 } },
    }) |array, valid, offsets| {
        try std.testing.expectEqual(@as(i64, @intCast(valid.len)), array.length);
        for (valid, 0..) |present, i| try std.testing.expectEqual(present, support.validAt(array, i));
        const inner = array.children.?[2];
        for ([_]*zparq.arrow.Array{ array.children.?[0], array.children.?[1], inner.children.?[1] }, offsets) |list, expected| {
            try std.testing.expectEqualSlices(i32, expected, listOffsets(list));
        }
    }
}

fn encodeRange(list: *std.ArrayList(u8), allocator: std.mem.Allocator, batch: *const zparq.ColumnChunk, entry_from: usize, entry_to: usize, slot_from: usize) !void {
    var slot = slot_from;
    for (entry_from..entry_to) |entry| {
        const definition: u16 = if (batch.definitionLevels()) |levels| levels[entry] else if (batch.max_definition_level == 0) 0 else @intFromBool(!batch.isNull(slot));
        const has_slot = definition >= batch.element_definition_level;
        try list.appendSlice(allocator, &std.mem.toBytes(definition));
        const repetition: u16 = if (batch.repetitionLevels()) |levels| levels[entry] else 0;
        try list.appendSlice(allocator, &std.mem.toBytes(repetition));
        if (!has_slot) continue;
        const valid = !batch.isNull(slot);
        try list.append(allocator, @intFromBool(valid));
        switch (batch.physical_type) {
            .byte_array => {
                const value = batch.byteArray(slot);
                try list.appendSlice(allocator, &std.mem.toBytes(@as(u32, @intCast(value.len))));
                try list.appendSlice(allocator, value);
            },
            .boolean => try list.append(allocator, @intFromBool(batch.boolean(slot))),
            else => |physical| {
                const width = physical.fixedWidth(batch.type_length) orelse return error.TypeMismatch;
                try list.appendSlice(allocator, batch.value_bytes.items[slot * width ..][0..width]);
            },
        }
        slot += 1;
    }
}

fn batchCost(batch: *const zparq.RecordBatch) usize {
    var cost: usize = 0;
    for (batch.columns) |view| {
        const source = view.batch;
        const flat = source.max_repetition_level == 0;
        if (source.physical_type == .byte_array) cost += 4;
        var slot: usize = if (flat) view.offset else 0;
        const first: usize = if (flat) view.offset else 0;
        const last: usize = if (flat) view.offset + view.len else source.len;
        for (first..last) |entry| {
            const definition: u16 = if (source.definitionLevels()) |levels| levels[entry] else if (source.max_definition_level == 0) 0 else @intFromBool(!source.isNull(slot));
            const has_slot = definition >= source.element_definition_level;
            const width: usize = switch (source.physical_type) {
                .boolean => 1,
                .byte_array => if (has_slot) source.byteArray(slot).len + 4 else 0,
                else => |physical| physical.fixedWidth(source.type_length).?,
            };
            cost += 4 + (if (has_slot) width + 1 else 0);
            if (has_slot) slot += 1;
        }
    }
    return cost;
}

fn compareWithReads(allocator: std.mem.Allocator, bytes: []const u8, rows: usize, budget: usize) !void {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    const leaves = reader.metadata.columns.len;
    const expected = try allocator.alloc(std.ArrayList(u8), leaves);
    defer {
        for (expected) |*list| list.deinit(allocator);
        allocator.free(expected);
    }
    for (expected) |*list| list.* = .empty;
    for (0..reader.metadata.row_groups.len) |group| {
        for (0..leaves) |column| {
            var batch = try reader.readColumn(allocator, group, column, .{});
            defer batch.deinit(allocator);
            try encodeRange(&expected[column], allocator, &batch, 0, batch.len, 0);
        }
    }

    const actual = try allocator.alloc(std.ArrayList(u8), leaves);
    defer {
        for (actual) |*list| list.deinit(allocator);
        allocator.free(actual);
    }
    for (actual) |*list| list.* = .empty;
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .max_rows = rows, .max_output_bytes = budget });
    defer stream.deinit();
    var total: usize = 0;
    while (try stream.next()) |batch| {
        try std.testing.expect(batch.rows > 0 and batch.rows <= rows);
        try std.testing.expect(batchCost(batch) <= budget);
        try std.testing.expectEqual(leaves, batch.columns.len);
        total += batch.rows;
        for (batch.columns, 0..) |view, column| {
            try std.testing.expectEqual(batch.rows, view.len);
            if (view.batch.max_repetition_level == 0) {
                try encodeRange(&actual[column], allocator, view.batch, view.offset, view.offset + view.len, view.offset);
            } else {
                try encodeRange(&actual[column], allocator, view.batch, 0, view.batch.len, 0);
            }
        }
    }
    var expected_rows: usize = 0;
    for (0..reader.metadata.row_groups.len) |group| expected_rows += @intCast(reader.metadata.row_groups[group].num_rows);
    try std.testing.expectEqual(expected_rows, total);
    for (expected, actual) |want, got| try std.testing.expectEqualSlices(u8, want.items, got.items);
}

const default_budget = 8 * 1024 * 1024;

fn streamsWithin(allocator: std.mem.Allocator, bytes: []const u8, budget: usize) !bool {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .max_output_bytes = budget });
    defer stream.deinit();
    while (stream.next() catch |err| switch (err) {
        error.OutputTooLarge => return false,
        else => return err,
    }) |_| {}
    return true;
}

fn smallestBudget(allocator: std.mem.Allocator, bytes: []const u8) !usize {
    var high: usize = 1;
    while (!try streamsWithin(allocator, bytes, high)) {
        high *= 2;
        if (high > 1 << 20) return error.TestUnexpectedResult;
    }
    var low: usize = 1;
    while (low < high) {
        const middle = low + (high - low) / 2;
        if (try streamsWithin(allocator, bytes, middle)) high = middle else low = middle + 1;
    }
    return low;
}

fn compareRewritten(allocator: std.mem.Allocator, source_bytes: []const u8, max_page_rows: usize, rows: usize, budget: usize) !void {
    var source = try zparq.openBuffer(allocator, source_bytes, .{});
    defer source.deinit();
    var arena: std.heap.ArenaAllocator = .init(allocator);
    defer arena.deinit();
    const table: Table = try .read(arena.allocator(), source_bytes);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try support.writeLeaves(allocator, &output.writer, source.metadata.schema, .{ .max_page_rows = max_page_rows }, table.columns);
    try compareWithReads(allocator, output.written(), rows, budget);
}

test "[integration] - [record batch reader]: every fixture matches whole-column and row reads" {
    inline for (all_fixtures) |bytes| {
        for ([_]usize{ 1, 2, 3, 5, 65_536 }) |rows| try compareWithReads(gpa, bytes, rows, default_budget);
    }
}

test "[integration] - [record batch reader]: nested records match row reads when pages split them" {
    inline for (.{ support.fixtures.nested, support.fixtures.nested_strings }) |bytes| {
        for ([_]usize{ 1, 2, 3 }) |max_page_rows| {
            for ([_]usize{ 1, 2, 65_536 }) |rows| try compareRewritten(gpa, bytes, max_page_rows, rows, default_budget);
        }
    }
}

test "[edge] - [record batch reader]: batches split by output budget carry records without loss" {
    inline for (.{ support.fixtures.nested, support.fixtures.nested_strings, support.fixtures.flat_plain }) |bytes| {
        const smallest = try smallestBudget(gpa, bytes);
        for ([_]usize{ smallest, 2 * smallest + 3 }) |budget| {
            try compareWithReads(gpa, bytes, 65_536, budget);
            for ([_]usize{ 1, 2 }) |max_page_rows| try compareRewritten(gpa, bytes, max_page_rows, 65_536, budget);
        }
    }
}

test "[unit] - [record batch reader]: selected fields come out in the requested order" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    const fields = [_]usize{ 5, 0 };
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &fields, .max_rows = 5 });
    defer stream.deinit();
    var expected_a = try reader.readColumn(gpa, 0, 5, .{});
    defer expected_a.deinit(gpa);
    var expected_b = try reader.readColumn(gpa, 0, 0, .{});
    defer expected_b.deinit(gpa);
    var offset: usize = 0;
    while (try stream.next()) |batch| {
        try std.testing.expectEqual(@as(usize, 2), batch.columns.len);
        for (0..batch.rows) |i| {
            try std.testing.expectEqual(expected_a.isNull(offset + i), batch.columns[0].isNull(i));
            try std.testing.expectEqualStrings(expected_a.byteArray(offset + i), batch.columns[0].byteArray(i));
            try std.testing.expectEqual(expected_b.isNull(offset + i), batch.columns[1].isNull(i));
        }
        offset += batch.rows;
    }
    try std.testing.expectEqual(expected_a.rowCount(), offset);
}

test "[unit] - [record batch reader]: rewind replays the same batches" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = 1 });
    defer stream.deinit();
    var first: usize = 0;
    while (try stream.next()) |_| first += 1;
    try std.testing.expectEqual(@as(?*const zparq.RecordBatch, null), try stream.next());
    stream.rewind();
    var second: usize = 0;
    while (try stream.next()) |_| second += 1;
    try std.testing.expectEqual(first, second);
    try std.testing.expectEqual(@as(usize, 4), second);
}

test "[edge] - [record batch reader]: an empty row group selection yields no batches" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .row_groups = &.{} });
    defer stream.deinit();
    try std.testing.expectEqual(@as(?*const zparq.RecordBatch, null), try stream.next());
}

test "[failure] - [record batch reader]: refuses a row group of zero rows whose chunks hold values" {
    var bytes: [support.fixtures.flat_plain.len]u8 = support.fixtures.flat_plain.*;
    const rows_of_the_group = 1257;
    try std.testing.expectEqual(@as(u8, 2 * 8), bytes[rows_of_the_group]);
    bytes[rows_of_the_group] = 0;
    var reader = try zparq.openBuffer(gpa, &bytes, .{});
    defer reader.deinit();
    try std.testing.expectError(error.InvalidMetadata, reader.readColumn(gpa, 0, 0, .{}));
    try std.testing.expectError(error.InvalidMetadata, zparq.RecordBatchReader.init(gpa, &reader, .{}));
}

test "[failure] - [record batch reader]: refuses a chunk whose declared size holds another page" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[0].total_compressed_size = 127;
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0} });
    defer stream.deinit();
    try std.testing.expectError(error.CorruptPage, stream.next());
}

test "[failure] - [record batch reader]: rejects bad options, fields, and row groups" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = 0 }));
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .max_output_bytes = 0 }));
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .max_header_bytes = 0 }));
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 0, 0 } }));
    try std.testing.expectError(error.ColumnOutOfRange, zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{9} }));
    try std.testing.expectError(error.RowGroupOutOfRange, zparq.RecordBatchReader.init(gpa, &reader, .{ .row_groups = &.{1} }));
}

test "[failure] - [record batch reader]: a record over the output limit fails and is never split" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_output_bytes = 16 });
    defer stream.deinit();
    try std.testing.expectError(error.OutputTooLarge, stream.next());
    try std.testing.expectError(error.CursorFailed, stream.next());
    stream.rewind();
    try std.testing.expectError(error.OutputTooLarge, stream.next());
}

test "[failure] - [record batch reader]: arrowSchema after an error returns CursorFailed" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_output_bytes = 16 });
    defer stream.deinit();
    try std.testing.expectError(error.OutputTooLarge, stream.next());
    try std.testing.expectError(error.CursorFailed, stream.arrowSchema());
    stream.rewind();
    var schema = try stream.arrowSchema();
    defer if (schema.release) |release| release(&schema);
}

test "[failure] - [record batch reader]: a page over the shared decode budget fails" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_decode_bytes = 1 });
    defer stream.deinit();
    try std.testing.expectError(error.DecodeTooLarge, stream.next());
}

test "[edge] - [record batch reader]: batches stop at the row limit" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = 3 });
    defer stream.deinit();
    var rows: usize = 0;
    while (try stream.next()) |batch| {
        try std.testing.expect(batch.rows >= 1 and batch.rows <= 3);
        rows += batch.rows;
    }
    try std.testing.expectEqual(@as(usize, 8), rows);
}

fn streamAll(allocator: std.mem.Allocator, bytes: []const u8) !void {
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .max_rows = 2 });
    defer stream.deinit();
    while (try stream.next()) |_| {}
}

test "[failure] - [record batch reader]: releases partial state on allocation failures" {
    try std.testing.checkAllAllocationFailures(gpa, streamAll, .{@as([]const u8, support.fixtures.nested)});
    try std.testing.checkAllAllocationFailures(gpa, streamAll, .{@as([]const u8, support.fixtures.flat_plain)});
}

const Thrift = struct {
    out: std.ArrayList(u8) = .empty,

    fn varint(t: *Thrift, value: u64) !void {
        var rest = value;
        while (rest >= 0x80) : (rest >>= 7) try t.out.append(gpa, @as(u8, @truncate(rest)) | 0x80);
        try t.out.append(gpa, @truncate(rest));
    }

    fn put(t: *Thrift, id: u8, value: anytype) !void {
        const kind: u8 = switch (@TypeOf(value)) {
            i32 => 5,
            i64 => 6,
            else => 8,
        };
        try t.out.appendSlice(gpa, &.{ kind, 2 * id });
        if (kind == 8) return t.text(value);
        try t.varint(2 * @as(u64, @intCast(value)));
    }

    fn text(t: *Thrift, value: []const u8) !void {
        try t.varint(value.len);
        try t.out.appendSlice(gpa, value);
    }

    fn list(t: *Thrift, id: u8, kind: enum(u8) { i32 = 5, text = 8, @"struct" = 12 }, len: usize) !void {
        try t.out.appendSlice(gpa, &.{ 9, 2 * id, 0xf0 | support.enumToInt(kind) });
        try t.varint(len);
    }

    fn open(t: *Thrift, id: u8) !void {
        try t.out.appendSlice(gpa, &.{ 12, 2 * id });
    }

    fn close(t: *Thrift, structs: usize) !void {
        try t.out.appendNTimes(gpa, 0, structs);
    }
};

const wide_leaves = 80;

const WideCodec = enum { brotli, zstd };

fn appendPayload(out: *std.ArrayList(u8), codec: WideCodec, value: [8]u8) !void {
    const zstd_magic = [_]u8{ 0x28, 0xb5, 0x2f, 0xfd };
    const window_of_1_mib = [_]u8{ 0x00, 0x50 };
    const last_raw_block_of_8 = [_]u8{ 0x41, 0x00, 0x00 };
    const brotli_plain_block_of_8 = [_]u8{ 0x70, 0x00, 0x10 };
    const brotli_end = [_]u8{0x03};
    switch (codec) {
        .zstd => try out.appendSlice(gpa, &(zstd_magic ++ window_of_1_mib ++ last_raw_block_of_8 ++ value)),
        .brotli => try out.appendSlice(gpa, &(brotli_plain_block_of_8 ++ value ++ brotli_end)),
    }
}

fn wideFile(leaves: usize, codec: WideCodec) ![]u8 {
    const int64 = support.enumToInt(zparq.PhysicalType.int64);
    const plain = support.enumToInt(zparq.Encoding.plain);
    const rle = support.enumToInt(zparq.Encoding.rle);
    var file: Thrift = .{};
    errdefer file.out.deinit(gpa);
    try file.out.appendSlice(gpa, "PAR1");
    var starts: [wide_leaves + 1]i64 = undefined;
    for (0..leaves) |leaf| {
        starts[leaf] = @intCast(file.out.items.len);
        var payload: std.ArrayList(u8) = .empty;
        defer payload.deinit(gpa);
        try appendPayload(&payload, codec, std.mem.toBytes(std.mem.nativeToLittle(i64, @as(i64, @intCast(1000 * leaf + 7)))));
        for ([_]i32{ 0, 8, @intCast(payload.items.len) }, 1..) |value, id| try file.put(@intCast(id), value);
        try file.open(5);
        for ([_]i32{ 1, plain, rle, rle }, 1..) |value, id| try file.put(@intCast(id), value);
        try file.close(2);
        try file.out.appendSlice(gpa, payload.items);
    }
    starts[leaves] = @intCast(file.out.items.len);

    try file.put(1, @as(i32, 1));
    try file.list(2, .@"struct", leaves + 1);
    try file.put(4, "schema");
    try file.put(5, @as(i32, @intCast(leaves)));
    try file.close(1);
    for (0..leaves) |leaf| {
        var name: [16]u8 = undefined;
        try file.put(1, int64);
        try file.put(3, @as(i32, 0));
        try file.put(4, try std.fmt.bufPrint(&name, "c{d}", .{leaf}));
        try file.close(1);
    }
    try file.put(3, @as(i64, 1));
    try file.list(4, .@"struct", 1);
    try file.list(1, .@"struct", leaves);
    for (0..leaves) |leaf| {
        var name: [16]u8 = undefined;
        const size = starts[leaf + 1] - starts[leaf];
        try file.put(2, starts[leaf]);
        try file.open(3);
        try file.put(1, int64);
        try file.list(2, .i32, 1);
        try file.varint(0);
        try file.list(3, .text, 1);
        try file.text(try std.fmt.bufPrint(&name, "c{d}", .{leaf}));
        try file.put(4, support.enumToInt(if (codec == .zstd) zparq.Codec.zstd else zparq.Codec.brotli));
        for ([_]i64{ 1, size, size }, 5..) |value, id| try file.put(@intCast(id), value);
        try file.put(9, starts[leaf]);
        try file.close(2);
    }
    try file.put(2, starts[leaves] - starts[0]);
    try file.put(3, @as(i64, 1));
    try file.close(2);
    const footer_len: u32 = @intCast(file.out.items.len - @as(usize, @intCast(starts[leaves])));
    try file.out.appendSlice(gpa, &std.mem.toBytes(std.mem.nativeToLittle(u32, footer_len)));
    try file.out.appendSlice(gpa, "PAR1");
    return file.out.toOwnedSlice(gpa);
}

test "[integration] - [record batch reader]: a wide zstd file whose frames declare windows reads under default limits" {
    const bytes = try wideFile(wide_leaves, .zstd);
    defer gpa.free(bytes);
    try compareWithReads(gpa, bytes, 65_536, default_budget);
}

test "[integration] - [record batch reader]: a wide brotli file shares one codec state across its leaves" {
    const bytes = try wideFile(wide_leaves, .brotli);
    defer gpa.free(bytes);
    try compareWithReads(gpa, bytes, 65_536, default_budget);
}

test "[failure] - [record batch reader]: leaves never alias each other's value buffers" {
    const bytes = try wideFile(8, .zstd);
    defer gpa.free(bytes);
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = 2 });
    defer stream.deinit();
    while (try stream.next()) |batch| {
        for (batch.columns, 0..) |first, i| {
            const a = first.batch.value_bytes.items;
            for (batch.columns[i + 1 ..]) |second| {
                const b = second.batch.value_bytes.items;
                const a_start = @intFromPtr(a.ptr);
                const b_start = @intFromPtr(b.ptr);
                try std.testing.expect(a_start + a.len <= b_start or b_start + b.len <= a_start);
            }
        }
    }
}

const Counting = struct {
    backing: std.mem.Allocator,
    live: usize = 0,
    peak: usize = 0,

    fn allocator(counting: *Counting) std.mem.Allocator {
        return .{ .ptr = counting, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn grew(counting: *Counting, len: usize) void {
        counting.live += len;
        counting.peak = @max(counting.peak, counting.live);
    }

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const counting: *Counting = @ptrCast(@alignCast(ptr));
        const result = counting.backing.rawAlloc(len, alignment, ra) orelse return null;
        counting.grew(len);
        return result;
    }

    fn resize(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const counting: *Counting = @ptrCast(@alignCast(ptr));
        if (!counting.backing.rawResize(bytes, alignment, len, ra)) return false;
        counting.live = counting.live - bytes.len + len;
        counting.peak = @max(counting.peak, counting.live);
        return true;
    }

    fn remap(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const counting: *Counting = @ptrCast(@alignCast(ptr));
        const result = counting.backing.rawRemap(bytes, alignment, len, ra) orelse return null;
        counting.live = counting.live - bytes.len + len;
        counting.peak = @max(counting.peak, counting.live);
        return result;
    }

    fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const counting: *Counting = @ptrCast(@alignCast(ptr));
        counting.backing.rawFree(bytes, alignment, ra);
        counting.live -= bytes.len;
    }
};

fn streamPeak(bytes: []const u8) !usize {
    var counting: Counting = .{ .backing = gpa };
    const allocator = counting.allocator();
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{});
    defer stream.deinit();
    while (try stream.next()) |_| {}
    return counting.peak;
}

test "[unit] - [record batch reader]: peak live bytes follow page sizes, not the leaf count" {
    const few = try wideFile(4, .zstd);
    defer gpa.free(few);
    const many = try wideFile(wide_leaves, .zstd);
    defer gpa.free(many);
    const few_peak = try streamPeak(few);
    const many_peak = try streamPeak(many);
    const window = @as(usize, 1 << 20) + std.compress.zstd.block_size_max;
    const growing_window = 2 * window;
    const each_leaf = 4 * 1024;
    try std.testing.expect(many_peak <= growing_window + wide_leaves * each_leaf);
    try std.testing.expect(many_peak <= few_peak + (wide_leaves - 4) * each_leaf);
}

test "[integration] - [record batch reader]: a page of many values streams under a budget of one batch" {
    const rows: usize = 1 << 20;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const values = try arena.allocator().alloc(i64, rows);
    for (values, 0..) |*value, i| value.* = @intCast(i);
    const table: Table = try .of(arena.allocator(), .{values});
    const bytes = try table.file(.{
        .compression = .uncompressed,
        .dictionary = .off,
        .max_page_rows = rows,
        .max_page_bytes = 16 * 1024 * 1024,
        .statistics = false,
        .page_index = false,
    }, Table.one_group);
    defer gpa.free(bytes);

    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = 4096, .max_decode_bytes = 2 * 1024 * 1024 });
    defer stream.deinit();
    var seen: usize = 0;
    while (try stream.next()) |batch| {
        const decoded = try batch.columns[0].values(i64);
        try std.testing.expectEqual(@as(i64, @intCast(seen)), decoded[0]);
        try std.testing.expectEqual(@as(i64, @intCast(seen + batch.rows - 1)), decoded[batch.rows - 1]);
        seen += batch.rows;
    }
    try std.testing.expectEqual(rows, seen);
}

fn groupedFile(rows: usize, group_rows: usize) ![]u8 {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const ids = try arena.allocator().alloc(i64, rows);
    const xs = try arena.allocator().alloc(f64, rows);
    for (ids, xs, 0..) |*id, *x, i| {
        id.* = @intCast(i *% 2654435761);
        x.* = @as(f64, @floatFromInt(i)) / 7.0;
    }
    const table: Table = try .of(arena.allocator(), .{ .id = ids, .x = xs });
    return table.file(.{ .compression = .uncompressed, .max_page_rows = 1024, .statistics = false, .page_index = false }, group_rows);
}

fn batchedPeak(bytes: []const u8, max_rows: usize) !usize {
    var counting: Counting = .{ .backing = gpa };
    const allocator = counting.allocator();
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .max_rows = max_rows });
    defer stream.deinit();
    var rows: usize = 0;
    while (try stream.next()) |batch| rows += batch.rows;
    try std.testing.expectEqual(@as(usize, 48 * 1024), rows);
    return counting.peak;
}

test "[property] - [record batch reader]: peak live bytes follow the batch, not the row-group size" {
    const rows: usize = 48 * 1024;
    var smaller_groups: ?usize = null;
    for ([_]usize{ 1024, 8 * 1024, rows }) |group_rows| {
        const file = try groupedFile(rows, group_rows);
        defer gpa.free(file);
        const peak = try batchedPeak(file, 1024);
        if (smaller_groups) |before| try std.testing.expect(peak <= before + before / 8);
        smaller_groups = peak;
    }
}

test "[property] - [record batch reader]: leaves of small pages read the same from a file as from a buffer" {
    const bytes = try groupedFile(48 * 1024, 8 * 1024);
    defer gpa.free(bytes);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    try tmp.dir.writeFile(io, .{ .sub_path = "small.parquet", .data = bytes });
    const file = try tmp.dir.openFile(io, "small.parquet", .{});
    defer file.close(io);
    var from_file = try zparq.openFile(gpa, io, file, .{});
    defer from_file.deinit();
    var from_buffer = try zparq.openBuffer(gpa, bytes, .{});
    defer from_buffer.deinit();
    for ([_]usize{ 700, 5000 }) |max_rows| {
        var streamed = try zparq.RecordBatchReader.init(gpa, &from_file, .{ .max_rows = max_rows });
        defer streamed.deinit();
        var expected = try zparq.RecordBatchReader.init(gpa, &from_buffer, .{ .max_rows = max_rows });
        defer expected.deinit();
        var rows: usize = 0;
        for (0..2) |_| {
            while (try expected.next()) |want| {
                const got = (try streamed.next()) orelse return error.TestUnexpectedResult;
                try std.testing.expectEqual(want.rows, got.rows);
                try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(try want.columns[0].values(i64)), std.mem.sliceAsBytes(try got.columns[0].values(i64)));
                try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(try want.columns[1].values(f64)), std.mem.sliceAsBytes(try got.columns[1].values(f64)));
                rows += got.rows;
            }
            try std.testing.expectEqual(null, try streamed.next());
            streamed.rewind();
            expected.rewind();
        }
        try std.testing.expectEqual(@as(usize, 2 * 48 * 1024), rows);
    }
}

fn exportedPeak(bytes: []const u8, max_rows: usize) !usize {
    var counting: Counting = .{ .backing = gpa };
    const allocator = counting.allocator();
    var reader = try zparq.openBuffer(allocator, bytes, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .max_rows = max_rows });
    defer stream.deinit();
    var rows: usize = 0;
    while (try stream.nextArray()) |next| {
        var array = next;
        rows += @intCast(array.length);
        array.release.?(&array);
    }
    try std.testing.expectEqual(@as(usize, 48 * 1024), rows);
    return counting.peak;
}

test "[property] - [record batch reader]: Arrow batches released in turn keep one window per leaf" {
    const max_rows: usize = 8 * 1024;
    const file = try groupedFile(48 * 1024, 48 * 1024);
    defer gpa.free(file);
    const descriptors_and_schema = 8 * 1024;
    try std.testing.expect(try exportedPeak(file, max_rows) <= try batchedPeak(file, max_rows) + descriptors_and_schema);
}

fn readRecordsWithin(allocator: std.mem.Allocator) !void {
    var reader = try zparq.openBuffer(allocator, support.fixtures.nested, .{});
    defer reader.deinit();
    {
        var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .fields = &.{0}, .max_rows = 1, .max_output_bytes = 16 });
        defer stream.deinit();
        if (stream.next()) |_| return error.TestUnexpectedResult else |err| {
            if (err == error.OutOfMemory) return err;
            try std.testing.expectEqual(error.OutputTooLarge, err);
        }
        try std.testing.expectError(error.CursorFailed, stream.next());
        stream.rewind();
        try std.testing.expectError(error.OutputTooLarge, stream.next());
    }
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .fields = &.{0}, .max_rows = 1, .max_output_bytes = 1024 });
    defer stream.deinit();
    var rows: usize = 0;
    while (try stream.next()) |_| rows += 1;
    try std.testing.expectEqual(@as(usize, 4), rows);
}

test "[failure] - [record batch reader]: bounds oversized records and cleans up partial output" {
    try readRecordsWithin(gpa);
    try std.testing.checkAllAllocationFailures(gpa, readRecordsWithin, .{});
}

test "[integration] - [record batch reader]: one-record batches keep complete repeated records and null containers" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .max_rows = 1 });
    defer stream.deinit();
    const expected = [_][]const i32{ &.{ 1, 2 }, &.{}, &.{}, &.{ 3, 0, 4 } };
    for (0..2) |_| {
        for (expected, 0..) |values, row| {
            const batch = (try stream.next()).?;
            try std.testing.expectEqual(@as(usize, 1), batch.rows);
            const record = batch.columns[0].batch;
            try std.testing.expectEqual(@as(usize, 1), record.rowCount());
            try support.expectValues(i32, values, try record.values(i32));
            var lists = try record.listView(gpa);
            defer lists.deinit(gpa);
            try std.testing.expectEqual(row == 1, lists.isNull(0));
        }
        try std.testing.expectEqual(@as(?*const zparq.RecordBatch, null), try stream.next());
        stream.rewind();
    }
}

fn readStringRecords(allocator: std.mem.Allocator) !void {
    var reader = try zparq.openBuffer(allocator, support.fixtures.nested_strings, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .fields = &.{0}, .max_rows = 1 });
    defer stream.deinit();
    var row: usize = 0;
    while (try stream.next()) |batch| {
        const record = batch.columns[0].batch;
        try std.testing.expectEqual(record.valueCount() + 1, record.byteArrayOffsets().len);
        var lists = try record.listView(allocator);
        defer lists.deinit(allocator);
        try std.testing.expectEqual(row == 0, lists.isNull(0));
        if (row == 2) try std.testing.expect(record.isNull(0));
        if (row == 3) {
            try std.testing.expectEqualStrings("a", record.byteArray(0));
            try std.testing.expect(record.isNull(1));
            try std.testing.expectEqualStrings("bb", record.byteArray(2));
        }
        row += 1;
    }
    try std.testing.expectEqual(@as(usize, 4), row);
}

test "[integration] - [record batch reader]: retains binary offset sentinels for empty and null lists" {
    try readStringRecords(gpa);
    try std.testing.checkAllAllocationFailures(gpa, readStringRecords, .{});
}

// --- Chosen columns ---

fn halvesMap(reader: *const zparq.Reader, columns: []const usize) bool {
    var keys = false;
    var values = false;
    for (columns) |column| {
        const path = reader.metadata.columns[column].path;
        if (path.len < 3 or !std.mem.eql(u8, path[1], "key_value")) continue;
        if (std.mem.eql(u8, path[2], "key")) keys = true else values = true;
    }
    return keys != values;
}

test "[property] - [columns]: any columns of nested files hold what a read of all columns holds" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for ([_][]const u8{ support.fixtures.nested, support.fixtures.struct_list, support.fixtures.case_types }) |bytes| {
        var reader = try zparq.openBuffer(gpa, bytes, .{});
        defer reader.deinit();
        var whole = try zparq.readRowGroup(gpa, &reader, 0);
        defer whole.deinit();
        const count = reader.metadata.columns.len;
        const subsets = @as(usize, 1) << @intCast(count);
        for (1..@min(subsets, 64)) |k| {
            const chosen = if (subsets <= 64) k else if (k <= count) @as(usize, 1) << @intCast(k - 1) else random.intRangeLessThan(usize, 1, subsets);
            var buffer: [16]usize = undefined;
            var columns: std.ArrayList(usize) = .initBuffer(&buffer);
            var kept: [16]bool = @splat(false);
            for (kept[0..count], 0..) |*keeps, column| {
                keeps.* = chosen >> @intCast(column) & 1 == 1;
                if (keeps.*) columns.appendAssumeCapacity(column);
            }
            var stream: RecordBatchReader = try .init(gpa, &reader, .{ .columns = columns.items });
            defer stream.deinit();
            const batch = (try stream.next()).?;
            try std.testing.expectEqual(columns.items.len, batch.columns.len);
            for (batch.columns, columns.items) |view, column| {
                var leaf = try reader.readColumn(gpa, 0, column, .{});
                defer leaf.deinit(gpa);
                try std.testing.expectEqual(leaf.len, if (view.batch.max_repetition_level == 0) view.len else view.batch.len);
                if (leaf.repetitionLevels()) |levels| try std.testing.expectEqualSlices(u16, levels, view.batch.repetitionLevels().?);
            }
            stream.rewind();
            if (halvesMap(&reader, columns.items)) {
                try std.testing.expectError(error.UnsupportedNesting, stream.nextArrow());
                continue;
            }
            var part = (try stream.nextArrow()).?;
            defer part.deinit();
            try std.testing.expectEqual(columns.items.len, cells.leafCount(&part.schema));
            try std.testing.expect(cells.isRead(&whole.schema, &part.schema, .{}, kept[0..count], 0));
            try std.testing.expect(cells.countsNulls(&part.schema, &part.array));
            try std.testing.expectEqual(whole.array.length, part.array.length);
            try std.testing.expectEqual(null, cells.difference(.of(&whole.schema, &whole.array, 0), .of(&part.schema, &part.array, 0), @intCast(whole.array.length), kept[0..count]));
        }
    }
}

test "[unit] - [columns]: fields come in the order their columns are listed" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    const columns = [_]usize{ reader.findColumn("point.y").?, reader.findColumn("list_i32.list.element").? };
    var stream: RecordBatchReader = try .init(gpa, &reader, .{ .columns = &columns });
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    try std.testing.expectEqual(2, schema.n_children);
    const point = schema.children.?[0];
    try std.testing.expectEqualStrings("point", std.mem.span(point.name.?));
    try std.testing.expectEqual(1, point.n_children);
    try std.testing.expectEqualStrings("y", std.mem.span(point.children.?[0].name.?));
    try std.testing.expectEqualStrings("list_i32", std.mem.span(schema.children.?[1].name.?));
}

test "[failure] - [columns]: columns that cannot be read are refused" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    try std.testing.expectError(error.ColumnOutOfRange, RecordBatchReader.init(gpa, &reader, .{ .columns = &.{3} }));
    try std.testing.expectError(error.InvalidOptions, RecordBatchReader.init(gpa, &reader, .{ .columns = &.{ 1, 1 } }));
    try std.testing.expectError(error.InvalidOptions, RecordBatchReader.init(gpa, &reader, .{ .columns = &.{1}, .fields = &.{0} }));
}

fn streamArrays(allocator: std.mem.Allocator, reader: *const zparq.Reader, options: Options) !void {
    var stream: RecordBatchReader = try .init(allocator, reader, options);
    defer stream.deinit();
    while (try stream.nextArray()) |next| {
        var array = next;
        array.release.?(&array);
    }
}

test "[failure] - [columns]: an allocation failure at any point leaks nothing" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    try std.testing.checkAllAllocationFailures(gpa, streamArrays, .{ &reader, Options{ .columns = &.{ 0, 2 } } });
}

// --- Dictionaries and views ---

const Form = enum { dictionary, views };

fn inForm(form: ?Form, fields: []const usize, rows: usize, bytes: usize) Options {
    return .{
        .fields = fields,
        .max_rows = rows,
        .max_output_bytes = bytes,
        .dictionary_fields = if (form == .dictionary) fields else &.{},
        .view_fields = if (form == .views) fields else &.{},
    };
}

const Values = struct {
    lists: [3]std.ArrayList(u8) = @splat(.empty),

    fn add(values: *Values, arena: std.mem.Allocator, field: usize, value: ?[]const u8) !void {
        const list = &values.lists[field];
        try list.append(arena, @intFromBool(value != null));
        const bytes = value orelse return;
        try list.appendSlice(arena, std.mem.asBytes(&bytes.len));
        try list.appendSlice(arena, bytes);
    }

    fn addArray(values: *Values, arena: std.mem.Allocator, schema: *const Arrow.Schema, array: *const Arrow.Array) !void {
        for (0..@intCast(array.n_children)) |field| for (0..@intCast(array.length)) |row| {
            const cell = cells.Cell.of(schema, array, row).child(field);
            try values.add(arena, field, if (cell.isNull()) null else cell.bytes());
        };
    }

    fn ofArrays(arena: std.mem.Allocator, reader: *const zparq.Reader, options: Options) !Values {
        var values: Values = .{};
        var stream: RecordBatchReader = try .init(gpa, reader, options);
        defer stream.deinit();
        var schema = try stream.arrowSchema();
        defer schema.release.?(&schema);
        while (try stream.nextArray()) |next| {
            var array = next;
            defer array.release.?(&array);
            try std.testing.expect(cells.countsNulls(&schema, &array));
            try values.addArray(arena, &schema, &array);
        }
        return values;
    }

    fn expectEqual(expected: Values, actual: Values) !void {
        for (expected.lists, actual.lists) |a, b| try std.testing.expectEqualSlices(u8, a.items, b.items);
    }
};

const Source = struct { bytes: []const u8, fields: []const usize };

const sources = [_]Source{
    .{ .bytes = support.fixtures.dictionary_fallback, .fields = &.{ 0, 1, 2 } },
    .{ .bytes = support.fixtures.delta_length_byte_array, .fields = &.{5} },
    .{ .bytes = support.fixtures.delta_byte_array, .fields = &.{5} },
};

test "[unit] - [dictionary and view output]: arrays in both forms hold the plain values, however batches are cut" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const text: *Typed = try .texts(a, "u", "text", &.{ "", null, "abc", "of 12 bytes.", "of 13 bytes, a", "h\u{e9}llo w\u{f6}rld \u{2713} \u{65e5}\u{672c}\u{8a9e}", null, "x", null, null, null, null });
    const blob: *Typed = try .texts(a, "z", "blob", &.{ "\x00\xff\x01", "", "\xfe\xff thirteen", "1", "2", "3", "4", "5", "6", "7", "8", "\x00" });
    const table: *Typed = try .table(a, 12, &.{ text, blob });
    var output: std.Io.Writer.Allocating = .init(a);
    var writer: zparq.writer.RecordWriter = try .init(gpa, &output.writer, &table.schema, .{ .max_group_rows = 4 });
    defer writer.deinit();
    try writer.writeArray(&table.array);
    try writer.finish();

    for (sources ++ [_]Source{.{ .bytes = output.written(), .fields = &.{ 0, 1 } }}) |source| {
        var reader = try zparq.openBuffer(gpa, source.bytes, .{});
        defer reader.deinit();
        for ([_][2]usize{ .{ 65_536, 8 << 20 }, .{ 37, 8 << 20 }, .{ 3, 8 << 20 }, .{ 65_536, 2048 } }) |limits| {
            const plain: Values = try .ofArrays(a, &reader, inForm(null, source.fields, limits[0], limits[1]));
            try std.testing.expect(plain.lists[0].items.len > 0);
            for ([_]Form{ .dictionary, .views }) |form| try plain.expectEqual(try .ofArrays(a, &reader, inForm(form, source.fields, limits[0], limits[1])));
        }
    }
}

fn chargeOf(view: zparq.ColumnView) usize {
    var bytes: usize = 4;
    for (0..view.len) |row| bytes += 13 + if (view.isNull(row)) 0 else view.byteArray(row).len;
    return bytes;
}

test "[unit] - [dictionary output]: a batch's dictionary has the entries that its rows name and no others" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    for (sources) |source| {
        var reader = try zparq.openBuffer(gpa, source.bytes, .{});
        defer reader.deinit();
        const plain: Values = try .ofArrays(a, &reader, inForm(null, source.fields, 65_536, 8 << 20));
        for ([_][2]usize{ .{ 65_536, 8 << 20 }, .{ 37, 8 << 20 }, .{ 3, 8 << 20 }, .{ 65_536, 2048 } }) |limits| {
            var values: Values = .{};
            var stream: RecordBatchReader = try .init(gpa, &reader, inForm(.dictionary, source.fields, limits[0], limits[1]));
            defer stream.deinit();
            while (try stream.next()) |batch| {
                var charge: usize = 0;
                for (batch.columns, 0..) |view, field| {
                    const entries = view.dictionary().?.offsets.len - 1;
                    const seen = try a.alloc(bool, entries);
                    @memset(seen, false);
                    for (view.indices().?, 0..) |index, row| {
                        if (!view.isNull(row)) seen[index] = true;
                        try values.add(a, field, if (view.isNull(row)) null else view.byteArray(row));
                    }
                    if (view.nullCount() < view.len) try std.testing.expect(std.mem.allEqual(bool, seen, true)) else try std.testing.expectEqual(1, entries);
                    charge += chargeOf(view);
                }
                try std.testing.expect(charge <= limits[1]);
            }
            try plain.expectEqual(values);
        }
    }
}

test "[failure] - [dictionary and view output]: fields that cannot have a form are refused by name" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    for ([_]Options{
        .{ .dictionary_fields = &.{ 0, 0 } },
        .{ .view_fields = &.{ 0, 0 } },
        .{ .dictionary_fields = &.{0}, .view_fields = &.{0} },
        .{ .fields = &.{1}, .dictionary_fields = &.{0} },
        .{ .fields = &.{1}, .view_fields = &.{0} },
        .{ .dictionary_fields = &.{0}, .max_rows = std.math.maxInt(i32) + 1 },
    }) |options| try std.testing.expectError(error.InvalidOptions, RecordBatchReader.init(gpa, &reader, options));
    try std.testing.expectError(error.ColumnOutOfRange, RecordBatchReader.init(gpa, &reader, .{ .dictionary_fields = &.{9} }));
    try std.testing.expectError(error.ColumnOutOfRange, RecordBatchReader.init(gpa, &reader, .{ .view_fields = &.{9} }));
    try std.testing.expectError(error.DictionaryUnsupported, RecordBatchReader.init(gpa, &reader, .{ .dictionary_fields = &.{3} }));
    try std.testing.expectError(error.ViewUnsupported, RecordBatchReader.init(gpa, &reader, .{ .view_fields = &.{3} }));

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const inner: *Typed = try .texts(a, "u", "text", &.{ "a", "b" });
    const table: *Typed = try .table(a, 2, &.{try .make(a, "+s", "group", 2, &.{null}, .{ .children = &.{inner} })});
    var output: std.Io.Writer.Allocating = .init(a);
    var writer: zparq.writer.RecordWriter = try .init(gpa, &output.writer, &table.schema, .{});
    defer writer.deinit();
    try writer.writeArray(&table.array);
    try writer.finish();
    for ([_][]const u8{ support.fixtures.nested_strings, output.written() }) |bytes| {
        var nested = try zparq.openBuffer(gpa, bytes, .{});
        defer nested.deinit();
        try std.testing.expectError(error.DictionaryUnsupported, RecordBatchReader.init(gpa, &nested, .{ .dictionary_fields = &.{0} }));
        try std.testing.expectError(error.ViewUnsupported, RecordBatchReader.init(gpa, &nested, .{ .view_fields = &.{0} }));
    }
}

test "[unit] - [dictionary output]: the exported schema is an int32 index over the value type" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    const Type = struct { []const u8, ?[]const u8 };
    for ([_]Options{ .{ .dictionary_fields = &.{ 0, 2 } }, .{ .view_fields = &.{ 0, 2 } } }, [_][3]Type{
        .{ .{ "i", "u" }, .{ "u", null }, .{ "i", "z" } },
        .{ .{ "vu", null }, .{ "u", null }, .{ "vz", null } },
    }) |options, expected| {
        var stream: RecordBatchReader = try .init(gpa, &reader, options);
        defer stream.deinit();
        var schema = try stream.arrowSchema();
        defer schema.release.?(&schema);
        for (expected, schema.children.?[0..3]) |known, child| {
            try std.testing.expectEqualStrings(known[0], std.mem.span(child.format.?));
            try std.testing.expectEqual(known[1] == null, child.dictionary == null);
            if (known[1]) |values| try std.testing.expectEqualStrings(values, std.mem.span(child.dictionary.?.format.?));
        }
    }
}

test "[unit] - [dictionary and view output]: arrays keep their values when the stream moves on, rewinds, and ends" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const fields = [_]usize{ 0, 1, 2 };
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    const plain: Values = try .ofArrays(a, &reader, inForm(null, &fields, 500, 8 << 20));
    for ([_]Form{ .dictionary, .views }) |form| {
        var held: std.ArrayList(Arrow.Array) = .empty;
        defer for (held.items) |*array| array.release.?(array);
        var schema: Arrow.Schema = undefined;
        {
            var stream: RecordBatchReader = try .init(gpa, &reader, inForm(form, &fields, 500, 8 << 20));
            defer stream.deinit();
            schema = try stream.arrowSchema();
            for (0..2) |_| {
                while (try stream.nextArray()) |array| try held.append(a, array);
                stream.rewind();
            }
        }
        defer schema.release.?(&schema);
        const batches = held.items.len / 2;
        try std.testing.expect(batches > 1);
        for ([_][]Arrow.Array{ held.items[0..batches], held.items[batches..] }) |arrays| {
            var values: Values = .{};
            for (arrays) |*array| try values.addArray(a, &schema, array);
            try plain.expectEqual(values);
        }
    }
}

test "[failure] - [dictionary and view output]: an allocation failure at any point leaks nothing" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    for ([_]Form{ .dictionary, .views }) |form| try std.testing.checkAllAllocationFailures(gpa, streamArrays, .{ &reader, inForm(form, &.{ 0, 1 }, 700, 8 << 20) });
}
