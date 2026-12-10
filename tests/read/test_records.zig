//! Record batches over selected fields: agreement with whole-column and row
//! reads, nested records across pages, batch and decode limits, and rejections.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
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

/// The offsets of a list array's `length` rows.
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
    // Rows 1 and 3 of `s` are null, and items 1, 2, 3, and 4 of the six in `items`.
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

/// Appends a canonical encoding of entries `[entry_from, entry_to)` of `batch`,
/// whose first slot is `slot_from`. Two batches with equal encodings hold the
/// same levels, null positions, and value bytes.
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
            else => {
                const width: usize = switch (batch.physical_type) {
                    .int32, .float => 4,
                    .int64, .double => 8,
                    .int96 => 12,
                    .fixed_len_byte_array => batch.type_length,
                    else => return error.TypeMismatch,
                };
                try list.appendSlice(allocator, batch.value_bytes.items[slot * width ..][0..width]);
            },
        }
        slot += 1;
    }
}

/// Logical output of a batch under the per-entry accounting that
/// `max_output_bytes` documents, plus the first offset of each byte-array leaf.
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
                .int32, .float => 4,
                .int64, .double => 8,
                .int96 => 12,
                .fixed_len_byte_array => source.type_length,
                .byte_array => if (has_slot) source.byteArray(slot).len + 4 else 0,
                else => 0,
            };
            cost += 4 + (if (has_slot) width + 1 else 0);
            if (has_slot) slot += 1;
        }
    }
    return cost;
}

/// Compares every leaf of every row group, read as one stream with `rows` records
/// per batch and `budget` output bytes per batch, against `readColumn`.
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
            // The whole chunk's entries and slots encode the same as its records
            // one after another, so a whole-column read is the oracle for both kinds.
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

/// Whether the whole fixture streams with `budget` output bytes per batch. Only
/// OutputTooLarge answers no; every other error is a failure.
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

/// The smallest output budget under which the fixture streams: the cost of its
/// largest single record. Batches at this budget hold one record each, and
/// records that would share a batch are carried to the next one.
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

/// Rewrites a fixture's columns with pages of `max_page_rows` entries, so that
/// repeated records cross page boundaries, and compares the result.
fn compareRewritten(allocator: std.mem.Allocator, source_bytes: []const u8, max_page_rows: usize, rows: usize, budget: usize) !void {
    var source = try zparq.openBuffer(allocator, source_bytes, .{});
    defer source.deinit();
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(allocator, &output.writer, source.metadata.schema, .{ .max_page_rows = max_page_rows });
    defer writer.deinit();
    try writer.beginRowGroup(@intCast(source.metadata.row_groups[0].num_rows));
    for (0..source.metadata.columns.len) |column| {
        var batch = try source.readColumn(allocator, 0, column, .{});
        defer batch.deinit(allocator);
        try writer.appendLeaf(&batch);
        try writer.endColumn();
    }
    try writer.finish();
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
    // Column 5 is the string field and column 0 the boolean field of flat_plain.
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
    // Byte 1257 of flat_plain.parquet is the row group's num_rows (8). Zeroed, the
    // chunks still declare 8 values, so a whole-column read refuses the group.
    var bytes: [support.fixtures.flat_plain.len]u8 = support.fixtures.flat_plain.*;
    try std.testing.expectEqual(@as(u8, 0x10), bytes[1257]);
    bytes[1257] = 0;
    var reader = try zparq.openBuffer(gpa, &bytes, .{});
    defer reader.deinit();
    try std.testing.expectError(error.InvalidMetadata, reader.readColumn(gpa, 0, 0, .{}));
    try std.testing.expectError(error.InvalidMetadata, zparq.RecordBatchReader.init(gpa, &reader, .{}));
}

test "[failure] - [record batch reader]: refuses a chunk whose declared size holds another page" {
    // The chunk of column b in flat_plain.parquet, declared up to the end of the
    // next chunk, holds a page of values after b's page (see test_columns).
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

/// Thrift compact-protocol writer for the fields of the hand-built file below.
const Thrift = struct {
    gpa: std.mem.Allocator,
    out: std.ArrayList(u8) = .empty,

    const Kind = enum(u8) { i32 = 5, i64 = 6, binary = 8, list = 9, @"struct" = 12 };

    fn deinit(t: *Thrift) void {
        t.out.deinit(t.gpa);
    }

    fn byte(t: *Thrift, value: u8) !void {
        try t.out.append(t.gpa, value);
    }

    fn varint(t: *Thrift, value: u64) !void {
        var rest = value;
        while (rest >= 0x80) : (rest >>= 7) try t.byte(@as(u8, @truncate(rest)) | 0x80);
        try t.byte(@truncate(rest));
    }

    fn zigzag(t: *Thrift, value: i64) !void {
        try t.varint(@bitCast((value << 1) ^ (value >> 63)));
    }

    /// Writes a field header whose id is `id`, as a delta from `last`.
    fn field(t: *Thrift, last: *i16, id: i16, kind: Kind) !void {
        const delta = id - last.*;
        if (delta > 0 and delta <= 15) {
            try t.byte(@as(u8, @intCast(delta)) << 4 | support.enumToInt(kind));
        } else {
            try t.byte(support.enumToInt(kind));
            try t.zigzag(id);
        }
        last.* = id;
    }

    fn i32Field(t: *Thrift, last: *i16, id: i16, value: i32) !void {
        try t.field(last, id, .i32);
        try t.zigzag(value);
    }

    fn i64Field(t: *Thrift, last: *i16, id: i16, value: i64) !void {
        try t.field(last, id, .i64);
        try t.zigzag(value);
    }

    fn binaryField(t: *Thrift, last: *i16, id: i16, value: []const u8) !void {
        try t.field(last, id, .binary);
        try t.binary(value);
    }

    fn binary(t: *Thrift, value: []const u8) !void {
        try t.varint(value.len);
        try t.out.appendSlice(t.gpa, value);
    }

    fn listHeader(t: *Thrift, len: usize, kind: Kind) !void {
        if (len < 15) {
            try t.byte(@as(u8, @intCast(len)) << 4 | support.enumToInt(kind));
        } else {
            try t.byte(0xf0 | support.enumToInt(kind));
            try t.varint(len);
        }
    }

    fn end(t: *Thrift) !void {
        try t.byte(0);
    }
};

/// Bytes of each hand-built page's value: one INT64.
const wide_value_len = 8;
/// Window descriptor of each hand-built frame: exponent 10 declares 2^20 bytes.
const wide_window_descriptor = 0x50;
const wide_leaves = 80;

/// Codec of the hand-built pages. Zstd pages declare a 1 MiB window; Brotli
/// pages are uncompressed meta-blocks, which need no prefix tables.
const WideCodec = enum { zstd, brotli };

/// Appends one page payload that decodes to `value`, the 8 bytes of one INT64.
fn appendPayload(allocator: std.mem.Allocator, out: *std.ArrayList(u8), codec: WideCodec, value: [wide_value_len]u8) !void {
    switch (codec) {
        .zstd => {
            // Frame header without content size, a window descriptor, one raw block.
            try out.appendSlice(allocator, &.{ 0x28, 0xb5, 0x2f, 0xfd, 0x00, wide_window_descriptor, 0x41, 0x00, 0x00 });
            try out.appendSlice(allocator, &value);
        },
        .brotli => {
            // WBITS 16, one uncompressed meta-block of 8 bytes, then the empty last meta-block.
            try out.appendSlice(allocator, &.{ 0x70, 0x00, 0x10 });
            try out.appendSlice(allocator, &value);
            try out.append(allocator, 0x03);
        },
    }
}

/// Builds a PAR1 file of `leaves` required INT64 columns with one row each, one
/// page per leaf, compressed with `codec`. Leaf `i` holds `1000 * i + 7`.
fn wideFile(allocator: std.mem.Allocator, leaves: usize, codec: WideCodec) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    try out.appendSlice(allocator, "PAR1");
    const offsets = try allocator.alloc(i64, leaves);
    defer allocator.free(offsets);
    const chunk_lens = try allocator.alloc(i64, leaves);
    defer allocator.free(chunk_lens);

    for (0..leaves) |leaf| {
        const value = std.mem.toBytes(std.mem.nativeToLittle(i64, @as(i64, @intCast(1000 * leaf + 7))));
        var payload: std.ArrayList(u8) = .empty;
        defer payload.deinit(allocator);
        try appendPayload(allocator, &payload, codec, value);

        var page: Thrift = .{ .gpa = allocator };
        defer page.deinit();
        var last: i16 = 0;
        try page.i32Field(&last, 1, 0);
        try page.i32Field(&last, 2, wide_value_len);
        try page.i32Field(&last, 3, @intCast(payload.items.len));
        try page.field(&last, 5, .@"struct");
        var data_last: i16 = 0;
        try page.i32Field(&data_last, 1, 1);
        try page.i32Field(&data_last, 2, 0);
        try page.i32Field(&data_last, 3, 3);
        try page.i32Field(&data_last, 4, 3);
        try page.end();
        try page.end();
        try page.out.appendSlice(allocator, payload.items);

        offsets[leaf] = @intCast(out.items.len);
        chunk_lens[leaf] = @intCast(page.out.items.len);
        try out.appendSlice(allocator, page.out.items);
    }

    var footer: Thrift = .{ .gpa = allocator };
    defer footer.deinit();
    var meta_last: i16 = 0;
    try footer.i32Field(&meta_last, 1, 1);
    try footer.field(&meta_last, 2, .list);
    try footer.listHeader(leaves + 1, .@"struct");
    var root_last: i16 = 0;
    try footer.binaryField(&root_last, 4, "schema");
    try footer.i32Field(&root_last, 5, @intCast(leaves));
    try footer.end();
    for (0..leaves) |leaf| {
        var name_buf: [16]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "c{d}", .{leaf});
        var elem_last: i16 = 0;
        try footer.i32Field(&elem_last, 1, 2);
        try footer.i32Field(&elem_last, 3, 0);
        try footer.binaryField(&elem_last, 4, name);
        try footer.end();
    }
    try footer.i64Field(&meta_last, 3, 1);
    try footer.field(&meta_last, 4, .list);
    try footer.listHeader(1, .@"struct");
    var group_last: i16 = 0;
    try footer.field(&group_last, 1, .list);
    try footer.listHeader(leaves, .@"struct");
    var total: i64 = 0;
    for (0..leaves) |leaf| {
        var name_buf: [16]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "c{d}", .{leaf});
        var chunk_last: i16 = 0;
        try footer.i64Field(&chunk_last, 2, offsets[leaf]);
        try footer.field(&chunk_last, 3, .@"struct");
        var column_last: i16 = 0;
        try footer.i32Field(&column_last, 1, 2);
        try footer.field(&column_last, 2, .list);
        try footer.listHeader(1, .i32);
        try footer.zigzag(0);
        try footer.field(&column_last, 3, .list);
        try footer.listHeader(1, .binary);
        try footer.binary(name);
        try footer.i32Field(&column_last, 4, switch (codec) {
            .zstd => 6,
            .brotli => 4,
        });
        try footer.i64Field(&column_last, 5, 1);
        try footer.i64Field(&column_last, 6, chunk_lens[leaf]);
        try footer.i64Field(&column_last, 7, chunk_lens[leaf]);
        try footer.i64Field(&column_last, 9, offsets[leaf]);
        try footer.end();
        try footer.end();
        total += chunk_lens[leaf];
    }
    try footer.i64Field(&group_last, 2, total);
    try footer.i64Field(&group_last, 3, 1);
    try footer.end();
    try footer.end();

    try out.appendSlice(allocator, footer.out.items);
    var footer_len: [4]u8 = undefined;
    std.mem.writeInt(u32, &footer_len, @intCast(footer.out.items.len), .little);
    try out.appendSlice(allocator, &footer_len);
    try out.appendSlice(allocator, "PAR1");
    return out.toOwnedSlice(allocator);
}

test "[integration] - [record batch reader]: a wide zstd file whose frames declare windows reads under default limits" {
    const bytes = try wideFile(gpa, wide_leaves, .zstd);
    defer gpa.free(bytes);
    try compareWithReads(gpa, bytes, 65_536, default_budget);
}

test "[integration] - [record batch reader]: a wide brotli file shares one codec state across its leaves" {
    const bytes = try wideFile(gpa, wide_leaves, .brotli);
    defer gpa.free(bytes);
    try compareWithReads(gpa, bytes, 65_536, default_budget);
}

test "[failure] - [record batch reader]: leaves never alias each other's value buffers" {
    const bytes = try wideFile(gpa, 8, .zstd);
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

/// Counts the live bytes of everything allocated through it, and their peak.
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

/// Peak live bytes of reading every batch of `bytes` under the default limits.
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
    const few = try wideFile(gpa, 4, .zstd);
    defer gpa.free(few);
    const many = try wideFile(gpa, wide_leaves, .zstd);
    defer gpa.free(many);
    const few_peak = try streamPeak(few);
    const many_peak = try streamPeak(many);
    // Frames decode one at a time, so one window is live at most. ArrayList grows
    // the window to 1.5 times its size, so one window peaks at twice the declared
    // size. Each further leaf adds footer and reader bookkeeping, a few KiB, and no window.
    const window = @as(usize, 1 << 20) + std.compress.zstd.block_size_max;
    try std.testing.expect(many_peak <= 2 * window + wide_leaves * 4 * 1024);
    try std.testing.expect(many_peak <= few_peak + (wide_leaves - 4) * 4 * 1024);
}

test "[integration] - [record batch reader]: a page of many values streams under a budget of one batch" {
    // One uncompressed PLAIN page of eight mebibytes, read in 4,096-row batches
    // under a two-mebibyte decode budget: the window holds one batch, not the page.
    const rows: usize = 1 << 20;
    var values: zparq.ColumnChunk = .{ .physical_type = .int64, .layout = .spaced, .len = rows, .value_count = rows, .row_count = rows };
    defer values.deinit(gpa);
    try values.value_bytes.resize(gpa, rows * 8);
    for (0..rows) |i| std.mem.writeInt(i64, values.value_bytes.items[i * 8 ..][0..8], @intCast(i), .little);

    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const fields = [_]zparq.writer.Field{.{ .name = "value", .physical_type = .int64, .nullable = false }};
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{
        .compression = .uncompressed,
        .dictionary = .off,
        .max_page_rows = rows,
        .max_page_bytes = 16 * 1024 * 1024,
        .statistics = false,
        .page_index = false,
    });
    defer writer.deinit();
    try writer.beginRowGroup(rows);
    try writer.appendColumn(.{ .batch = &values, .offset = 0, .len = rows });
    try writer.endColumn();
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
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

/// The same `rows` rows of an int64 and a double column, written in row groups
/// of `group_rows` rows and pages of 1,024 rows. Caller frees.
fn groupedFile(allocator: std.mem.Allocator, rows: usize, group_rows: usize) ![]u8 {
    var ints: zparq.ColumnChunk = .{ .physical_type = .int64, .layout = .spaced, .len = rows, .value_count = rows, .row_count = rows };
    defer ints.deinit(gpa);
    var doubles: zparq.ColumnChunk = .{ .physical_type = .double, .layout = .spaced, .len = rows, .value_count = rows, .row_count = rows };
    defer doubles.deinit(gpa);
    try ints.value_bytes.resize(gpa, rows * 8);
    try doubles.value_bytes.resize(gpa, rows * 8);
    for (0..rows) |i| {
        std.mem.writeInt(i64, ints.value_bytes.items[i * 8 ..][0..8], @intCast(i *% 2654435761), .little);
        std.mem.writeInt(u64, doubles.value_bytes.items[i * 8 ..][0..8], @bitCast(@as(f64, @floatFromInt(i)) / 7.0), .little);
    }

    var output: std.Io.Writer.Allocating = .init(allocator);
    errdefer output.deinit();
    const fields = [_]zparq.writer.Field{
        .{ .name = "id", .physical_type = .int64, .nullable = false },
        .{ .name = "x", .physical_type = .double, .nullable = false },
    };
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{ .compression = .uncompressed, .max_page_rows = 1024, .statistics = false, .page_index = false });
    defer writer.deinit();
    var start: usize = 0;
    while (start < rows) : (start += group_rows) {
        const len = @min(group_rows, rows - start);
        try writer.beginRowGroup(len);
        try writer.appendColumn(.{ .batch = &ints, .offset = start, .len = len });
        try writer.endColumn();
        try writer.appendColumn(.{ .batch = &doubles, .offset = start, .len = len });
        try writer.endColumn();
    }
    try writer.finish();
    return output.toOwnedSlice();
}

/// Peak live bytes of reading every batch of `bytes` in batches of `max_rows` rows.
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
    var peaks: [3]usize = undefined;
    for ([_]usize{ 1024, 8 * 1024, rows }, &peaks) |group_rows, *peak| {
        const file = try groupedFile(gpa, rows, group_rows);
        defer gpa.free(file);
        peak.* = try batchedPeak(file, 1024);
    }
    // Every file has the same pages, so a stream whose memory follows the batch
    // holds the same windows for each, and fewer groups leave less footer
    // metadata. A stream that held a row group would grow with it: read in
    // batches of the whole file, these files peak at about 67, 163, and 800 KiB.
    // Each larger group size may not exceed the one before by more than 1/8.
    try std.testing.expect(peaks[1] <= peaks[0] + peaks[0] / 8);
    try std.testing.expect(peaks[2] <= peaks[1] + peaks[1] / 8);
}

test "[property] - [record batch reader]: leaves of small pages read the same from a file as from a buffer" {
    // Pages of 8 KiB, so a read of the file serves more than one of them, and the two
    // leaves take turns. A second stream starts over on the same reader.
    const bytes = try groupedFile(gpa, 48 * 1024, 8 * 1024);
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

/// Peak live bytes of exporting every batch of `bytes` as an Arrow array of `max_rows`
/// rows, each released before the next one is asked for.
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
    const file = try groupedFile(gpa, 48 * 1024, 48 * 1024);
    defer gpa.free(file);
    // The two columns hold 8 bytes per row, so a second window per leaf would add
    // 128 KiB. The descriptors and the schema plan of an export take a few KiB.
    try std.testing.expect(try exportedPeak(file, max_rows) <= try batchedPeak(file, max_rows) + 8 * 1024);
}

/// Reads the nested fixture's first field one record per batch with a budget of
/// `max_output_bytes`. The first record alone exceeds 16 bytes, so the first
/// batch fails and nothing else is returned.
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
