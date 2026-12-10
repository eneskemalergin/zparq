//! Column decoding through `Reader.readColumn`. Expected values are the
//! values `tools/fixtures.py` gave PyArrow 25.0.1 or DuckDB 1.5.5 to write.

const std = @import("std");

const zparq = @import("zparq");
const support = @import("../support.zig");

const flat_plain = support.fixtures.flat_plain;
const nested = support.fixtures.nested;
const dictionary_v2 = support.fixtures.dictionary_v2;
const duckdb_flat_plain = support.fixtures.duckdb_flat_plain;
const duckdb_nullable = support.fixtures.duckdb_nullable;
const plain_crc = support.fixtures.plain_crc;
const snappy_v1 = support.fixtures.snappy_v1;
const snappy_v2 = support.fixtures.snappy_v2;

const gpa = std.testing.allocator;

fn expectValidity(batch: *const zparq.ColumnChunk, expected: []const bool) !void {
    try std.testing.expectEqual(expected.len, batch.len);
    var nulls: usize = 0;
    for (expected, 0..) |present, i| {
        try std.testing.expectEqual(!present, batch.isNull(i));
        nulls += @intFromBool(!present);
    }
    try std.testing.expectEqual(nulls, batch.null_entries);
}

fn expectFlatColumns(bytes: []const u8) !void {
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();

    {
        var batch = try reader.readColumn(gpa, 0, 0, .{});
        defer batch.deinit(gpa);
        try expectValidity(&batch, &.{ true, false, true, true, false, true, true, true });
        const want = [_]bool{ true, false, false, true, false, false, true, true };
        for (want, 0..) |value, i| try std.testing.expectEqual(value, batch.boolean(i));
    }
    {
        var batch = try reader.readColumn(gpa, 0, 1, .{});
        defer batch.deinit(gpa);
        try std.testing.expectEqual(@as(usize, 0), batch.null_entries);
        try support.expectValues(i32, &.{ 1, -2, 3, -4, 5, -6, 7, -8 }, try batch.values(i32));
        try std.testing.expectError(error.TypeMismatch, batch.values(i64));
    }
    {
        var batch = try reader.readColumn(gpa, 0, 2, .{});
        defer batch.deinit(gpa);
        try expectValidity(&batch, &.{ true, false, true, true, false, true, true, true });
        try support.expectValues(i64, &.{ 10, 0, -30, 40, 0, 1 << 62, std.math.minInt(i64), 0 }, try batch.values(i64));
    }
    {
        var batch = try reader.readColumn(gpa, 0, 3, .{});
        defer batch.deinit(gpa);
        try expectValidity(&batch, &.{ true, true, true, false, true, true, true, true });
        const values = try batch.values(f32);
        try support.expectValues(f32, &.{ 0.5, 1.5, -2.25, 0, 4.0, 5.5 }, values[0..6]);
        try std.testing.expect(std.math.isPositiveInf(values[6]));
        try std.testing.expect(std.math.signbit(values[7]) and values[7] == 0);
    }
    {
        var batch = try reader.readColumn(gpa, 0, 4, .{});
        defer batch.deinit(gpa);
        try expectValidity(&batch, &.{ true, false, true, true, false, true, true, true });
        const values = try batch.values(f64);
        try support.expectValues(f64, &.{ 1.0, 0, 3.25, -4.5, 0, 6.0, 7.75 }, values[0..7]);
        try std.testing.expect(std.math.isNan(values[7]));
    }
    {
        var batch = try reader.readColumn(gpa, 0, 5, .{});
        defer batch.deinit(gpa);
        try expectValidity(&batch, &.{ true, false, true, true, false, true, true, true });
        const want = [_][]const u8{ "a", "", "", "hello", "", "zz", "été", comptime support.repeat("x", 40) };
        for (want, 0..) |value, i| try std.testing.expectEqualStrings(value, batch.byteArray(i));
        try std.testing.expectEqual(@as(usize, 9), batch.byteArrayOffsets().len);
    }
    {
        var batch = try reader.readColumn(gpa, 0, 6, .{});
        defer batch.deinit(gpa);
        try expectValidity(&batch, &.{ true, true, false, true, true, false, true, true });
        const want = [_][]const u8{ "abcd", "efgh", "\x00\x00\x00\x00", "ijkl", "mnop", "\x00\x00\x00\x00", "qrst", "uvwx" };
        for (want, 0..) |value, i| try std.testing.expectEqualStrings(value, batch.byteArray(i));
    }
}

test "[failure] - [columns]: the comparisons refuse a moved null, a changed value, and a missing row" {
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    // Column 2 is an i64 column whose nulls are rows 1 and 4.
    {
        var batch = try reader.readColumn(gpa, 0, 2, .{});
        defer batch.deinit(gpa);
        try std.testing.expectError(error.TestExpectedEqual, expectValidity(&batch, &.{ true, true, true, true, false, true, true, true }));
    }
    {
        var expected = try reader.readColumn(gpa, 0, 2, .{});
        defer expected.deinit(gpa);
        var moved = try reader.readColumn(gpa, 0, 2, .{});
        defer moved.deinit(gpa);
        // Rows 1 and 2 swap their null flags, so the null count is unchanged.
        moved.validity_bits.items[0] ^= 0b110;
        try std.testing.expectError(error.TestExpectedEqual, support.expectSameBatch(&expected, &moved));
    }
    {
        var expected = try reader.readColumn(gpa, 0, 2, .{});
        defer expected.deinit(gpa);
        var changed = try reader.readColumn(gpa, 0, 2, .{});
        defer changed.deinit(gpa);
        // The low byte of the first value, which is present.
        changed.value_bytes.items[0] ^= 1;
        try std.testing.expectError(error.TestExpectedEqual, support.expectSameBatch(&expected, &changed));
    }
    {
        var expected = try reader.readColumn(gpa, 0, 2, .{});
        defer expected.deinit(gpa);
        var short = try reader.readColumn(gpa, 0, 2, .{});
        defer short.deinit(gpa);
        short.len -= 1;
        try std.testing.expectError(error.TestExpectedEqual, support.expectSameBatch(&expected, &short));
    }
}

test "[integration] - [plain columns]: preserves physical values and nulls in uncompressed and Snappy pages" {
    for ([_][]const u8{ flat_plain, snappy_v1, snappy_v2 }) |bytes| try expectFlatColumns(bytes);
}

test "[integration] - [plain columns]: preserves physical values and nulls in Brotli pages" {
    try expectFlatColumns(support.fixtures.brotli_v1);
}

test "[integration] - [encoded columns]: preserves independently written Gzip and byte-stream-split values" {
    try expectFlatColumns(support.fixtures.gzip_v1);
    try expectFlatColumns(support.fixtures.gzip_v2);
    try expectFlatColumns(support.fixtures.byte_stream_split);
    try expectFlatColumns(support.fixtures.zstd_v1);
    try expectFlatColumns(support.fixtures.zstd_v2);
    try expectFlatColumns(support.fixtures.delta_length_byte_array);
    try expectFlatColumns(support.fixtures.delta_byte_array);
    try expectFlatColumns(support.fixtures.delta_fixed);
}

test "[regression] - [columns]: DuckDB-written copies read every value" {
    // DuckDB writes FIXED_LEN_BYTE_ARRAY as BYTE_ARRAY, whose null slots are
    // empty, so the copy's binary column is not compared with the flat helper.
    {
        var reader = try zparq.openBuffer(gpa, duckdb_flat_plain, .{});
        defer reader.deinit();
        {
            var batch = try reader.readColumn(gpa, 0, 0, .{});
            defer batch.deinit(gpa);
            try expectValidity(&batch, &.{ true, false, true, true, false, true, true, true });
            const want = [_]bool{ true, false, false, true, false, false, true, true };
            for (want, 0..) |value, i| try std.testing.expectEqual(value, batch.boolean(i));
        }
        {
            var batch = try reader.readColumn(gpa, 0, 2, .{});
            defer batch.deinit(gpa);
            try expectValidity(&batch, &.{ true, false, true, true, false, true, true, true });
            try support.expectValues(i64, &.{ 10, 0, -30, 40, 0, 1 << 62, std.math.minInt(i64), 0 }, try batch.values(i64));
        }
        {
            var batch = try reader.readColumn(gpa, 0, 5, .{});
            defer batch.deinit(gpa);
            try expectValidity(&batch, &.{ true, false, true, true, false, true, true, true });
            const want = [_][]const u8{ "a", "", "", "hello", "", "zz", "été", comptime support.repeat("x", 40) };
            for (want, 0..) |value, i| try std.testing.expectEqualStrings(value, batch.byteArray(i));
        }
    }

    var reader = try zparq.openBuffer(gpa, duckdb_nullable, .{});
    defer reader.deinit();

    {
        var batch = try reader.readColumn(gpa, 0, 0, .{});
        defer batch.deinit(gpa);
        var present: [64]bool = undefined;
        for (&present, 0..) |*value, i| value.* = i % 5 != 2;
        try expectValidity(&batch, &present);
        var want: [64]i64 = undefined;
        for (&want, 0..) |*value, i| value.* = if (i % 5 == 2) 0 else @as(i64, @intCast(i)) * 7919 - 1000;
        try support.expectValues(i64, &want, try batch.values(i64));
    }
    {
        var batch = try reader.readColumn(gpa, 0, 1, .{});
        defer batch.deinit(gpa);
        var present: [64]bool = undefined;
        for (&present, 0..) |*value, i| value.* = i % 9 != 4;
        try expectValidity(&batch, &present);
        const colors = [_][]const u8{ "red", "green", "blue", "amber" };
        for (0..64) |i| {
            const want: []const u8 = if (i % 9 == 4) "" else colors[i % 4];
            try std.testing.expectEqualStrings(want, batch.byteArray(i));
        }
    }
    {
        // Each row is a null list, an empty list, or [tN, NULL]. The entries
        // of the first two take no element slot; [tN, NULL] takes two slots.
        const names = [_][]const u8{ "t0", "t1", "t2" };
        var want: [82]?[]const u8 = undefined;
        var n: usize = 0;
        for (0..64) |i| {
            if (i % 7 == 3 or i % 4 == 0) continue;
            want[n] = names[i % 3];
            want[n + 1] = null;
            n += 2;
        }
        try std.testing.expectEqual(want.len, n);
        var batch = try reader.readColumn(gpa, 0, 2, .{});
        defer batch.deinit(gpa);
        try std.testing.expectEqual(@as(usize, 105), batch.len);
        try std.testing.expectEqual(@as(usize, 64), batch.null_entries);
        try std.testing.expectEqual(want.len, batch.valueCount());
        for (want, 0..) |entry, e| {
            try std.testing.expectEqual(entry == null, batch.isNull(e));
            if (entry) |value| try std.testing.expectEqualStrings(value, batch.byteArray(e));
        }
    }
}

test "[integration] - [plain columns]: dense layout keeps only present values" {
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();

    var batch = try reader.readColumn(gpa, 0, 2, .{ .layout = .dense });
    defer batch.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 8), batch.len);
    try std.testing.expectEqual(@as(usize, 2), batch.null_entries);
    try support.expectValues(i64, &.{ 10, -30, 40, 1 << 62, std.math.minInt(i64), 0 }, try batch.values(i64));

    try reader.readColumnInto(gpa, 0, 5, .{ .layout = .dense }, &batch);
    try std.testing.expectEqual(@as(usize, 6), batch.valueCount());
    const want = [_][]const u8{ "a", "", "hello", "zz", "été", comptime support.repeat("x", 40) };
    for (want, 0..) |value, i| try std.testing.expectEqualStrings(value, batch.byteArray(i));
}

test "[integration] - [nested columns]: lists get one slot per element and row offsets" {
    var reader = try zparq.openBuffer(gpa, nested, .{});
    defer reader.deinit();

    // [[1, 2], null, [], [3, null, 4]]
    var batch = try reader.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 7), batch.len);
    try std.testing.expectEqual(@as(usize, 4), batch.rowCount());
    try std.testing.expectEqual(@as(usize, 3), batch.null_entries);
    try std.testing.expectEqualSlices(u16, &.{ 3, 3, 0, 1, 3, 2, 3 }, batch.definitionLevels().?);
    try std.testing.expectEqualSlices(u16, &.{ 0, 1, 0, 0, 0, 1, 1 }, batch.repetitionLevels().?);
    try support.expectValues(i32, &.{ 1, 2, 3, 0, 4 }, try batch.values(i32));
    for ([_]bool{ false, false, false, true, false }, 0..) |is_null, slot| {
        try std.testing.expectEqual(is_null, batch.isNull(slot));
    }

    var lists = try batch.listView(gpa);
    defer lists.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 4), lists.len());
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 2, 2, 5 }, lists.offsets);
    for ([_]bool{ false, true, false, false }, 0..) |is_null, row| {
        try std.testing.expectEqual(is_null, lists.isNull(row));
    }
}

test "[integration] - [nested columns]: dense lists keep only present elements" {
    var reader = try zparq.openBuffer(gpa, nested, .{});
    defer reader.deinit();

    var batch = try reader.readColumn(gpa, 0, 0, .{ .layout = .dense });
    defer batch.deinit(gpa);
    try support.expectValues(i32, &.{ 1, 2, 3, 4 }, try batch.values(i32));
    var lists = try batch.listView(gpa);
    defer lists.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 2, 2, 4 }, lists.offsets);

    var flat = try reader.readColumn(gpa, 0, 1, .{});
    defer flat.deinit(gpa);
    try std.testing.expectError(error.NotRepeated, flat.listView(gpa));
}

test "[integration] - [nested columns]: struct fields keep definition levels with spaced values" {
    var reader = try zparq.openBuffer(gpa, nested, .{});
    defer reader.deinit();

    // point: [{x: 1, y: null}, null, {x: 3, y: 4}, {x: null, y: 6}]
    var x = try reader.readColumn(gpa, 0, 1, .{});
    defer x.deinit(gpa);
    try expectValidity(&x, &.{ true, false, true, false });
    try std.testing.expectEqualSlices(u16, &.{ 2, 0, 2, 1 }, x.definitionLevels().?);
    try support.expectValues(f64, &.{ 1.0, 0, 3.0, 0 }, try x.values(f64));
    try std.testing.expectEqual(@as(?[]const u16, null), x.repetitionLevels());

    var y = try reader.readColumn(gpa, 0, 2, .{});
    defer y.deinit(gpa);
    try std.testing.expectEqualSlices(u16, &.{ 1, 0, 2, 2 }, y.definitionLevels().?);
    try support.expectValues(f64, &.{ 0, 0, 4.0, 6.0 }, try y.values(f64));
}

test "[failure] - [columns]: rejects out-of-range row groups and columns" {
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    try std.testing.expectError(error.RowGroupOutOfRange, reader.readColumn(gpa, 1, 0, .{}));
    try std.testing.expectError(error.ColumnOutOfRange, reader.readColumn(gpa, 0, 7, .{}));
}

test "[failure] - [columns]: rejects inconsistent row counts before reserving flat values" {
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    for ([_]i64{ 0, 7, 9, 1_000_000_000 }) |count| {
        reader.metadata.row_groups[0].columns[2].num_values = count;
        try std.testing.expectError(error.InvalidMetadata, reader.readColumn(std.testing.failing_allocator, 0, 2, .{}));
    }
    reader.metadata.row_groups[0].columns[2].num_values = 8;
    var batch = try reader.readColumn(gpa, 0, 2, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 8), batch.rowCount());

    var lists = try zparq.openBuffer(gpa, nested, .{});
    defer lists.deinit();
    lists.metadata.row_groups[0].num_rows = 5;
    try std.testing.expectError(error.InvalidMetadata, lists.readColumnInto(gpa, 0, 0, .{}, &batch));
    lists.metadata.row_groups[0].num_rows = 4;
    try lists.readColumnInto(gpa, 0, 0, .{}, &batch);
    try std.testing.expectEqual(@as(usize, 4), batch.rowCount());
}

test "[failure] - [columns]: enforces byte budgets and permits reuse after failure" {
    var reader = try zparq.openBuffer(gpa, flat_plain, .{ .max_chunk_bytes = 84 });
    defer reader.deinit();
    try std.testing.expectError(error.ChunkTooLarge, reader.readColumn(std.testing.failing_allocator, 0, 1, .{}));
    reader.options.max_chunk_bytes = 85;
    var batch = try reader.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 8), batch.rowCount());

    reader.options.max_chunk_bytes = std.math.maxInt(usize);
    reader.options.max_decode_bytes = 0;
    try std.testing.expectError(error.DecodeTooLarge, reader.readColumn(std.testing.failing_allocator, 0, 1, .{}));
    try std.testing.expectError(error.DecodeTooLarge, reader.readColumnInto(gpa, 0, 1, .{}, &batch));
    reader.options.max_decode_bytes = 256;
    try std.testing.expectError(error.DecodeTooLarge, reader.readColumn(gpa, 0, 5, .{}));
    reader.options.max_decode_bytes = 4096;
    reader.metadata.row_groups[0].num_rows = 1_000_000_000;
    reader.metadata.row_groups[0].columns[2].num_values = 1_000_000_000;
    try std.testing.expectError(error.DecodeTooLarge, reader.readColumn(std.testing.failing_allocator, 0, 2, .{ .layout = .dense }));
    reader.metadata.row_groups[0].num_rows = 8;
    reader.metadata.row_groups[0].columns[2].num_values = 8;
    try reader.readColumnInto(gpa, 0, 5, .{}, &batch);
    try std.testing.expectEqualStrings("hello", batch.byteArray(3));
    try std.testing.expectError(error.OutOfMemory, reader.readColumn(std.testing.failing_allocator, 0, 1, .{}));
}

/// One required int64 column of `rows` random values as one Snappy page, which Snappy
/// cannot shrink, so the stored page is as large as its values. Caller frees.
fn snappyPage(rows: usize, random: std.Random, encoding: zparq.writer.IntegerEncoding, checksums: bool) ![]u8 {
    var values: zparq.ColumnChunk = .{ .physical_type = .int64, .layout = .spaced, .len = rows, .value_count = rows, .row_count = rows };
    defer values.deinit(gpa);
    try values.value_bytes.resize(gpa, rows * 8);
    random.bytes(values.value_bytes.items);
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    const fields = [_]zparq.writer.Field{.{ .name = "value", .physical_type = .int64, .nullable = false }};
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{ .compression = .snappy, .encodings = .{ .integer = encoding }, .max_page_rows = rows, .max_page_bytes = 1 << 24, .checksums = checksums });
    defer writer.deinit();
    try writer.beginRowGroup(rows);
    try writer.appendColumn(.{ .batch = &values, .offset = 0, .len = rows });
    try writer.endColumn();
    try writer.finish();
    return output.toOwnedSlice();
}

test "[property] - [columns]: a large Snappy page reads from a file as from a buffer, damaged or not" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const rows = 40_000;
    // PLAIN values are read as their page is decompressed. The streams of BYTE_STREAM_SPLIT
    // need the whole page, whose stored bytes are read from a file in pieces.
    for ([_]zparq.writer.IntegerEncoding{ .plain, .byte_stream_split }, [_]bool{ true, false }) |encoding, checksums| {
        const bytes = try snappyPage(rows, random, encoding, checksums);
        defer gpa.free(bytes);
        try tmp.dir.writeFile(io, .{ .sub_path = "page.parquet", .data = bytes });
        const file = try tmp.dir.openFile(io, "page.parquet", .{ .mode = .read_write });
        defer file.close(io);
        var from_file = try zparq.openFile(gpa, io, file, .{});
        defer from_file.deinit();
        var from_buffer = try zparq.openBuffer(gpa, bytes, .{});
        defer from_buffer.deinit();
        const chunk = from_buffer.metadata.row_groups[0].columns[0];
        const start: usize = @intCast(chunk.data_page_offset);
        const size: usize = @intCast(chunk.total_compressed_size);
        // Larger than the 256 KiB that a file source reads at a time.
        try std.testing.expect(size > 300_000);
        var batch: zparq.ColumnChunk = .{};
        defer batch.deinit(gpa);
        var expected: zparq.ColumnChunk = .{};
        defer expected.deinit(gpa);
        // The page undamaged, then with one byte changed: the bytes after its header,
        // which hold the block's size and first tag, and places across its pieces.
        for (0..12) |round| {
            const at = start + switch (round) {
                0...5 => 20 + 8 * round,
                else => random.uintLessThan(usize, size - 100) + 100,
            };
            if (round > 0) {
                bytes[at] ^= 0x5a;
                try file.writePositionalAll(io, bytes[at..][0..1], at);
            }
            defer if (round > 0) {
                bytes[at] ^= 0x5a;
                file.writePositionalAll(io, bytes[at..][0..1], at) catch unreachable;
            };
            if (from_buffer.readColumnInto(gpa, 0, 0, .{}, &expected)) {
                try from_file.readColumnInto(gpa, 0, 0, .{}, &batch);
                try std.testing.expectEqual(@as(usize, rows), batch.len);
                try std.testing.expectEqualSlices(u8, expected.value_bytes.items, batch.value_bytes.items);
            } else |err| {
                try std.testing.expect(round > 0);
                try std.testing.expectError(err, from_file.readColumnInto(gpa, 0, 0, .{}, &batch));
            }
        }
    }
}

/// Appends the rows of `view`: the bytes of an INT64, and the length and bytes of a byte array,
/// or the largest length for a null.
fn appendRows(list: *std.ArrayList(u8), view: zparq.ColumnView) !void {
    if (view.batch.physical_type == .int64) return list.appendSlice(gpa, std.mem.sliceAsBytes(try view.values(i64)));
    for (0..view.len) |i| {
        const value: []const u8 = if (view.isNull(i)) "" else view.byteArray(i);
        const length: u32 = if (view.isNull(i)) std.math.maxInt(u32) else @intCast(value.len);
        try list.appendSlice(gpa, std.mem.asBytes(&length));
        try list.appendSlice(gpa, value);
    }
}

test "[property] - [columns]: a Snappy page too large to hold whole gives its values on every path" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    // Each file has one page of more than 256 KiB: PLAIN integers, PLAIN byte arrays with nulls
    // and a value of 200,000 bytes, and indices of 16 bits.
    for ([_]struct { rows: usize, text: bool, dictionary: bool }{
        .{ .rows = 40_000, .text = false, .dictionary = false },
        .{ .rows = 4_000, .text = true, .dictionary = false },
        .{ .rows = 140_000, .text = false, .dictionary = true },
    }, 0..) |case, k| {
        var source: zparq.ColumnChunk = .{ .physical_type = if (case.text) .byte_array else .int64, .max_definition_level = @intFromBool(case.text), .len = case.rows, .value_count = case.rows, .row_count = case.rows };
        defer source.deinit(gpa);
        if (case.text) {
            const text = "a text whose parts come again and again, now and then with a number in it: ";
            try source.validity_bits.appendNTimes(gpa, 0xff, (case.rows + 7) / 8);
            try source.offsets.append(gpa, 0);
            for (0..case.rows) |row| {
                if (row % 5 == 3) {
                    source.validity_bits.items[row / 8] &= ~(@as(u8, 1) << @intCast(row % 8));
                    source.null_slots += 1;
                } else if (row == 2_000) {
                    for (0..50_000) |_| try source.bytes.appendSlice(gpa, std.mem.asBytes(&random.int(u32)));
                } else try source.bytes.print(gpa, "{s}{d}", .{ text[0..random.uintLessThan(usize, text.len)], random.int(u16) });
                try source.offsets.append(gpa, @intCast(source.bytes.items.len));
            }
            source.null_entries = source.null_slots;
        } else for (0..case.rows) |row| {
            const value: i64 = if (case.dictionary) @intCast(row * 7 % 33_000) else random.int(u20);
            try source.value_bytes.appendSlice(gpa, std.mem.asBytes(&value));
        }
        var output: std.Io.Writer.Allocating = .init(gpa);
        defer output.deinit();
        var writer = try zparq.writer.Writer.init(gpa, &output.writer, &.{.{ .name = "v", .physical_type = source.physical_type, .nullable = case.text }}, .{ .compression = .snappy, .dictionary = if (case.dictionary) .all else .off, .max_page_rows = case.rows, .max_page_bytes = 1 << 24, .checksums = k == 0 });
        defer writer.deinit();
        const whole: zparq.ColumnView = .{ .batch = &source, .offset = 0, .len = case.rows };
        try writer.writeBatch(&.{whole});
        try writer.finish();
        var expected: std.ArrayList(u8) = .empty;
        defer expected.deinit(gpa);
        try appendRows(&expected, whole);

        try tmp.dir.writeFile(io, .{ .sub_path = "page.parquet", .data = output.written() });
        const file = try tmp.dir.openFile(io, "page.parquet", .{});
        defer file.close(io);
        for ([_]bool{ true, false }) |buffered| {
            var reader = if (buffered) try zparq.openBuffer(gpa, output.written(), .{}) else try zparq.openFile(gpa, io, file, .{});
            defer reader.deinit();
            var rows: std.ArrayList(u8) = .empty;
            defer rows.deinit(gpa);
            var column = try reader.readColumn(gpa, 0, 0, .{});
            defer column.deinit(gpa);
            try appendRows(&rows, .{ .batch = &column, .offset = 0, .len = column.len });
            try std.testing.expectEqualSlices(u8, expected.items, rows.items);
            if (buffered) continue;

            rows.clearRetainingCapacity();
            var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{});
            defer cursor.deinit();
            while (try cursor.next()) |view| try appendRows(&rows, view);
            try std.testing.expectEqualSlices(u8, expected.items, rows.items);

            rows.clearRetainingCapacity();
            var records = try zparq.RecordBatchReader.init(gpa, &reader, .{});
            defer records.deinit();
            while (try records.next()) |batch| try appendRows(&rows, batch.columns[0]);
            try std.testing.expectEqualSlices(u8, expected.items, rows.items);
        }
    }
}

test "[integration] - [columns]: file reads obey chunk limits without padding allocations" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    try tmp.dir.writeFile(io, .{ .sub_path = "flat.parquet", .data = flat_plain });
    const file = try tmp.dir.openFile(io, "flat.parquet", .{});
    defer file.close(io);
    var reader = try zparq.openFile(gpa, io, file, .{ .max_chunk_bytes = 85, .max_decode_bytes = 4096 });
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    try support.expectValues(i32, &.{ 1, -2, 3, -4, 5, -6, 7, -8 }, try batch.values(i32));
    reader.options.max_chunk_bytes = 84;
    try std.testing.expectError(error.ChunkTooLarge, reader.readColumnInto(gpa, 0, 1, .{}, &batch));
}

test "[failure] - [columns]: a file shortened after open fails reads past its new end" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    try tmp.dir.writeFile(io, .{ .sub_path = "flat.parquet", .data = flat_plain });
    const file = try tmp.dir.openFile(io, "flat.parquet", .{ .mode = .read_write });
    defer file.close(io);
    var reader = try zparq.openFile(gpa, io, file, .{});
    defer reader.deinit();
    // A chunk is read up to its declared end. Column 0 ends at byte 46, so it
    // still reads from a file cut there; column 1 starts past the new end.
    try file.setLength(io, 46);
    var batch = try reader.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try std.testing.expectError(error.Truncated, reader.readColumn(gpa, 0, 1, .{}));
}

test "[failure] - [columns]: a page that ends past its declared chunk end is refused on every path" {
    // point.x starts at byte 80 with a 63-byte page header and 23 bytes of
    // payload, so its page ends at byte 166. A declared size of 74 ends the
    // chunk at 154, inside the payload. This writer's pages never end past
    // their chunks, so every read path refuses the page.
    var reader = try zparq.openBuffer(gpa, nested, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[1].total_compressed_size = 74;
    try std.testing.expectError(error.Truncated, reader.readColumn(gpa, 0, 1, .{}));
    try std.testing.expectError(error.Truncated, reader.readColumn(gpa, 0, 1, .{ .layout = .dense }));
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 1, .{ .max_rows = 4096, .max_output_bytes = 1024 * 1024 });
    defer cursor.deinit();
    try std.testing.expectError(error.Truncated, cursor.next());
}

test "[failure] - [columns]: a chunk of a row group with no rows refuses values on every path" {
    // Column i32 of flat_plain.parquet holds 8 values in one page. Its row group and
    // chunk declare none, so every read path must refuse the values the page holds.
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].num_rows = 0;
    reader.metadata.row_groups[0].columns[1].num_values = 0;
    try std.testing.expectError(error.InvalidMetadata, reader.readColumn(gpa, 0, 1, .{}));
    try std.testing.expectError(error.InvalidMetadata, reader.readColumn(gpa, 0, 1, .{ .layout = .dense }));
    try std.testing.expectError(error.InvalidMetadata, zparq.readRowGroupFields(gpa, &reader, 0, &.{1}));
    try std.testing.expectError(error.InvalidMetadata, zparq.ColumnCursor.init(&reader, 0, 1, .{ .max_rows = 4096, .max_output_bytes = 1024 * 1024 }));
    const fields = [_]usize{1};
    try std.testing.expectError(error.InvalidMetadata, zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &fields }));
}

test "[failure] - [columns]: a page holding more values than its chunk is CorruptPage on every path" {
    // The i32 chunk of flat_plain.parquet holds its 8 values in one page. Declared
    // as a 4-row group with 4 values, the page holds more values than the chunk.
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].num_rows = 4;
    reader.metadata.row_groups[0].columns[1].num_values = 4;
    try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 1, .{}));
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 1, .{ .max_rows = 4096, .max_output_bytes = 1024 * 1024 });
    defer cursor.deinit();
    try std.testing.expectError(error.CorruptPage, cursor.next());
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{1} });
    defer stream.deinit();
    try std.testing.expectError(error.CorruptPage, stream.next());
}

test "[failure] - [columns]: a chunk whose declared size holds another page is refused on every path" {
    // Column b of flat_plain.parquet ends its page at byte 46, where column i32 begins.
    // Declared up to the end of column i32's chunk (byte 131), the chunk holds b's
    // page and then a page of 8 values. The pages must fill the declared size, so
    // every path refuses.
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[0].total_compressed_size = 127;
    try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{}));
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 4096, .max_output_bytes = 1024 * 1024 });
    defer cursor.deinit();
    try std.testing.expectError(error.CorruptPage, cursor.next());
}

test "[integration] - [columns]: a parquet-mr 1.2.8 file may end a page in its padding" {
    // The same chunk, declared 74 bytes, read from a file that names a writer
    // whose chunks can run past the declared end.
    var reader = try zparq.openBuffer(gpa, nested, .{});
    defer reader.deinit();
    reader.metadata.created_by = "parquet-mr version 1.2.8 (build 0fda28af84b9746396014ad6a415b90592a98b3b)";
    reader.metadata.row_groups[0].columns[1].total_compressed_size = 74;
    var batch = try reader.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 4), batch.len);
    try std.testing.expectEqual(@as(usize, 2), batch.null_entries);
}

/// Opens `bytes` with `options` and reads every column of every row group
/// into one reused batch.
fn readEveryColumn(allocator: std.mem.Allocator, bytes: []const u8, options: zparq.ReaderOptions) !void {
    var reader = try zparq.openBuffer(allocator, bytes, options);
    defer reader.deinit();
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(allocator);
    for (0..reader.metadata.row_groups.len) |group| {
        for (0..reader.metadata.columns.len) |column| {
            try reader.readColumnInto(allocator, group, column, .{}, &batch);
        }
    }
}

test "[failure] - [columns]: budgeted decoding preserves allocation errors and cleanup" {
    const budget: zparq.ReaderOptions = .{ .max_decode_bytes = 16 * 1024 };
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, flat_plain), budget });
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, dictionary_v2), budget });
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, snappy_v1), budget });
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, snappy_v2), budget });
}

test "[failure] - [Snappy columns]: honors page and decode limits" {
    // Six INT64 values occupy 48 bytes; the prefixed definition levels occupy six.
    var reader = try zparq.openBuffer(gpa, snappy_v1, .{ .max_uncompressed_page_bytes = 53 });
    defer reader.deinit();
    try std.testing.expectError(error.PageTooLarge, reader.readColumn(gpa, 0, 2, .{}));
    reader.options.max_uncompressed_page_bytes = 54;
    reader.options.max_decode_bytes = 256;
    try std.testing.expectError(error.DecodeTooLarge, reader.readColumn(gpa, 0, 2, .{}));
    reader.options.max_decode_bytes = 4096;
    var batch = try reader.readColumn(gpa, 0, 2, .{});
    defer batch.deinit(gpa);
    try support.expectValues(i64, &.{ 10, 0, -30, 40, 0, 1 << 62, std.math.minInt(i64), 0 }, try batch.values(i64));
}

test "[integration] - [columns]: dictionary v2 pages preserve nulls across row groups" {
    var reader = try zparq.openBuffer(gpa, dictionary_v2, .{ .max_decode_bytes = 16 * 1024 });
    defer reader.deinit();
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(gpa);
    const expected = [_][]const i64{ &.{ 1, 0, 2, 1 }, &.{ 2, 0, 1, 2 }, &.{1} };
    const dense = [_][]const i64{ &.{ 1, 2, 1 }, &.{ 2, 1, 2 }, &.{1} };
    const strings = [_][]const ?[]const u8{
        &.{ comptime support.repeat("a", 100), null, comptime support.repeat("b", 200), comptime support.repeat("a", 100) },
        &.{ comptime support.repeat("c", 1024), null, comptime support.repeat("d", 2048), comptime support.repeat("c", 1024) },
        &.{"z"},
    };
    try std.testing.expectEqual(expected.len, reader.metadata.row_groups.len);
    for (expected, dense, 0..) |spaced_values, dense_values, group| {
        try reader.readColumnInto(gpa, group, 0, .{}, &batch);
        try support.expectValues(i64, spaced_values, try batch.values(i64));
        try std.testing.expectEqual(spaced_values.len - dense_values.len, batch.null_entries);
        if (group < 2) try std.testing.expect(batch.isNull(1));
        try reader.readColumnInto(gpa, group, 0, .{ .layout = .dense }, &batch);
        try support.expectValues(i64, dense_values, try batch.values(i64));
        try reader.readColumnInto(gpa, group, 1, .{}, &batch);
        for (strings[group], 0..) |value, index| {
            if (value) |present| {
                try std.testing.expectEqualStrings(present, batch.byteArray(index));
            } else try std.testing.expect(batch.isNull(index));
        }
    }
}

test "[integration] - [columns]: preserves PLAIN bits and verifies page checksums" {
    var bytes = plain_crc.*;
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(gpa);
    const last: usize = blk: {
        var reader = try zparq.openBuffer(gpa, &bytes, .{});
        defer reader.deinit();
        const chunk = reader.metadata.row_groups[0].columns[0];
        try reader.readColumnInto(gpa, 0, 0, .{}, &batch);
        try support.expectValues(i32, &.{ 1, 2, 3 }, try batch.values(i32));
        try reader.readColumnInto(gpa, 0, 1, .{}, &batch);
        const values = try batch.values(f32);
        try std.testing.expectEqual(@as(usize, 3), values.len);
        // Signaling NaNs and negative zero must survive a physical read unchanged.
        for (values, [_]u32{ 0x7f800001, 0xff800001, 0x80000000 }) |value, expected| {
            try std.testing.expectEqual(expected, @as(u32, @bitCast(value)));
        }
        break :blk @intCast(chunk.data_page_offset + chunk.total_compressed_size - 1);
    };

    bytes[last] ^= 0xff;
    var corrupt = try zparq.openBuffer(gpa, &bytes, .{});
    defer corrupt.deinit();
    try std.testing.expectError(error.PageChecksumMismatch, corrupt.readColumnInto(gpa, 0, 0, .{}, &batch));
    corrupt.options.verify_checksums = false;
    try corrupt.readColumnInto(gpa, 0, 0, .{}, &batch);
    try std.testing.expectEqual(@as(usize, 3), batch.rowCount());
    // The flipped byte is the top byte of the last value: 0x00000003 becomes 0xff000003.
    try std.testing.expectEqual(@as(i32, -16777213), (try batch.values(i32))[2]);
}

test "[failure] - [columns]: frees partial state on every allocation failure" {
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, flat_plain), zparq.ReaderOptions{} });
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, nested), zparq.ReaderOptions{} });
}

test "[failure] - [columns]: refuses encrypted, external, unsupported, and mismatched chunks" {
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    const chunk = &reader.metadata.row_groups[0].columns[2];

    chunk.encrypted = true;
    try std.testing.expectError(error.Encrypted, reader.readColumn(gpa, 0, 2, .{}));
    chunk.encrypted = false;
    chunk.has_metadata = false;
    try std.testing.expectError(error.InvalidMetadata, reader.readColumn(gpa, 0, 2, .{}));
    chunk.has_metadata = true;
    chunk.file_path = "other.parquet";
    try std.testing.expectError(error.ExternalColumnChunk, reader.readColumn(gpa, 0, 2, .{}));
    chunk.file_path = null;
    chunk.physical_type = .int32;
    try std.testing.expectError(error.InvalidMetadata, reader.readColumn(gpa, 0, 2, .{}));
    chunk.physical_type = .int64;
    chunk.total_compressed_size = -1;
    try std.testing.expectError(error.InvalidMetadata, reader.readColumn(gpa, 0, 2, .{}));
    chunk.total_compressed_size = 117;
    chunk.codec = .lzo;
    try std.testing.expectError(error.UnsupportedCompression, reader.readColumn(gpa, 0, 2, .{}));
    chunk.codec = .uncompressed;
    var batch = try reader.readColumn(gpa, 0, 2, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 8), batch.rowCount());
}

test "[integration] - [plain columns]: countTrue counts true Boolean values in a batch and its views" {
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 4), batch.countTrue());

    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 3 });
    defer cursor.deinit();
    var total: usize = 0;
    while (try cursor.next()) |view| total += view.countTrue();
    try std.testing.expectEqual(@as(usize, 4), total);
}

test "[failure] - [columns]: refuses unknown page types, encodings, and physical types" {
    // The first page header starts at byte 4; its page type is the zigzag varint
    // after field 1. Value 4 is not a Parquet page type.
    var page_type = flat_plain.*;
    try std.testing.expectEqual(@as(u8, 0), page_type[5]);
    page_type[5] = 0x08;
    var bad_page = try zparq.openBuffer(gpa, &page_type, .{});
    defer bad_page.deinit();
    try std.testing.expectError(error.UnsupportedPage, bad_page.readColumn(gpa, 0, 0, .{}));

    // A data page header with num_values 8, PLAIN values, and RLE levels. The
    // value encoding 4 (BIT_PACKED) is not one the reader decodes.
    const header = [_]u8{ 0x15, 0x10, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06 };
    var encoding = flat_plain.*;
    const at = std.mem.indexOf(u8, &encoding, &header) orelse return error.TestUnexpectedResult;
    encoding[at + 3] = 0x08;
    var bad_encoding = try zparq.openBuffer(gpa, &encoding, .{});
    defer bad_encoding.deinit();
    try std.testing.expectError(error.UnsupportedEncoding, bad_encoding.readColumn(gpa, 0, 0, .{}));

    var physical = try zparq.openBuffer(gpa, flat_plain, .{});
    defer physical.deinit();
    const unknown: zparq.PhysicalType = support.enumFromInt(zparq.PhysicalType, 9);
    physical.metadata.columns[0].physical_type = unknown;
    physical.metadata.row_groups[0].columns[0].physical_type = unknown;
    try std.testing.expectError(error.UnsupportedPhysicalType, physical.readColumn(gpa, 0, 0, .{}));
}

test "[failure] - [columns]: refuses a footer count past the default decode budget" {
    // Column 5 is a byte array. Its footer count alone asks for more than the
    // default budget, so the offsets reservation is refused before any page is
    // read. The dense layout reserves no validity bitmap first.
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].num_rows = 1 << 31;
    reader.metadata.row_groups[0].columns[5].num_values = 1 << 31;
    try std.testing.expectError(error.DecodeTooLarge, reader.readColumn(std.testing.failing_allocator, 0, 5, .{ .layout = .dense }));
}

const int32_column: zparq.metadata.Column = .{
    .node = 0,
    .path = &.{"x"},
    .physical_type = .int32,
    .type_length = 0,
    .max_definition_level = 0,
    .max_repetition_level = 0,
    .element_definition_level = 0,
};

/// Opens a reader whose one row group has one chunk of `column`, made of `chunk`
/// bytes that the writer would not produce. Eight zero bytes follow the chunk,
/// where a footer tail would be.
fn openChunk(
    allocator: std.mem.Allocator,
    chunk: []const u8,
    column: zparq.metadata.Column,
    num_values: i64,
    codec: zparq.Codec,
    options: zparq.ReaderOptions,
) !zparq.Reader {
    var arena = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    const memory = arena.allocator();
    const bytes = try memory.alloc(u8, chunk.len + 8);
    @memcpy(bytes[0..chunk.len], chunk);
    @memset(bytes[chunk.len..], 0);
    const columns = try memory.dupe(zparq.metadata.Column, &.{column});
    const chunks = try memory.dupe(zparq.metadata.ColumnChunk, &.{.{
        .has_metadata = true,
        .physical_type = column.physical_type,
        .codec = codec,
        .num_values = num_values,
        .total_compressed_size = @intCast(chunk.len),
    }});
    const groups = try memory.dupe(zparq.metadata.RowGroup, &.{.{ .num_rows = num_values, .total_byte_size = 0, .columns = chunks }});
    return .{
        .gpa = allocator,
        .arena = arena,
        .source = .{ .buffer = bytes },
        .footer_len = 0,
        .metadata = .{
            .version = 1,
            .num_rows = num_values,
            .schema = &.{},
            .columns = columns,
            .row_groups = groups,
            .key_value_metadata = &.{},
            .created_by = null,
            .column_orders = &.{},
            .encrypted = false,
        },
        .options = options,
    };
}

test "[unit] - [compression]: decodes a Brotli page under a small decode budget" {
    // V1 data page: one required INT32 whose 4-byte value is a 13-byte Brotli stream of "abab".
    const stream = [_]u8{ 0x62, 0x00, 0x00, 0x00, 0x54, 0x98, 0x58, 0x01, 0x02, 0x49, 0x01, 0x50, 0x07 };
    const header = [_]u8{ 0x15, 0, 0x15, 8, 0x15, 26, 0x2c, 0x15, 2, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0 };
    const bytes = header ++ stream;
    // libbrotlidec allocates the stream's prefix tables outside the budget,
    // so a 2 KiB budget covers the page's own buffers.
    var reader = try openChunk(gpa, &bytes, int32_column, 1, .brotli, .{ .max_decode_bytes = 2048 });
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 0, .{ .layout = .dense });
    defer batch.deinit(gpa);
    try std.testing.expectEqualSlices(u8, "abab", batch.value_bytes.items);
}

test "[unit] - [compression]: a Snappy page body keeps capacity for the page alone" {
    // V1 data page: one required INT32 whose 4-byte value is a 6-byte Snappy block of "abab".
    const stream = [_]u8{ 4, 0x0c, 'a', 'b', 'a', 'b' };
    const header = [_]u8{ 0x15, 0, 0x15, 8, 0x15, 12, 0x2c, 0x15, 2, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0 };
    const bytes = header ++ stream;
    var reader = try openChunk(gpa, &bytes, int32_column, 1, .snappy, .{});
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 0, .{ .layout = .dense });
    defer batch.deinit(gpa);
    try std.testing.expectEqualSlices(u8, "abab", batch.value_bytes.items);
    // The body is sized to its page, not to the growth `resize` would allow.
    try std.testing.expectEqual(@as(usize, 4), reader.scratch.decompressed.capacity);
}

test "[failure] - [data page]: a PLAIN value section with bytes past its values is corrupt" {
    // A required INT32 v1 page of two values with one byte past them: type
    // DATA_PAGE, sizes 9, num_values 2, PLAIN values, RLE levels.
    const bytes = [_]u8{ 0x15, 0x00, 0x15, 0x12, 0x15, 0x12, 0x2c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 1, 0, 0, 0, 2, 0, 0, 0, 9 };
    var reader = try openChunk(gpa, &bytes, int32_column, 2, .uncompressed, .{});
    defer reader.deinit();
    try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{ .layout = .dense }));
}

test "[unit] - [data page]: eight zero bytes after the values are the padding of fastparquet" {
    // A required INT32 v1 page of two values: type DATA_PAGE, sizes 8, num_values 2, PLAIN
    // values, RLE levels. The two sizes count the bytes after the values too.
    const page = [_]u8{ 0x15, 0x00, 0x15, 0x10, 0x15, 0x10, 0x2c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 1, 0, 0, 0, 2, 0, 0, 0 };
    for (0..18) |extra| {
        for ([_]u8{ 0, 1 }) |last| {
            var bytes: [page.len + 18]u8 = @splat(0);
            bytes[0..page.len].* = page;
            bytes[3] += @intCast(extra * 2);
            bytes[5] += @intCast(extra * 2);
            if (extra > 0) bytes[page.len + extra - 1] = last;
            var reader = try openChunk(gpa, bytes[0 .. page.len + extra], int32_column, 2, .uncompressed, .{});
            defer reader.deinit();
            if (extra == 0 or (extra == 8 and last == 0)) {
                var batch = try reader.readColumn(gpa, 0, 0, .{});
                defer batch.deinit(gpa);
                try support.expectValues(i32, &.{ 1, 2 }, try batch.values(i32));
            } else try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{}));
        }
    }
}

/// Appends `size` as the Thrift compact protocol stores an i32.
fn appendSize(list: *std.ArrayList(u8), size: usize) !void {
    var left = 2 * size;
    while (left >= 0x80) : (left >>= 7) try list.append(gpa, @as(u8, @truncate(left)) | 0x80);
    try list.append(gpa, @intCast(left));
}

/// Bytes that Snappy compresses alone.
const snappy_block = 64 * 1024;

/// A required v1 page of `values` PLAIN values, whose `body` is stored as Snappy literals of a
/// block each. Caller frees.
fn literalPage(body: []const u8, values: usize) ![]u8 {
    // A Snappy block is its length, then for each literal a tag, its length less one, and its bytes.
    var stored: std.ArrayList(u8) = .empty;
    defer stored.deinit(gpa);
    var length = body.len;
    while (length >= 0x80) : (length >>= 7) try stored.append(gpa, @as(u8, @truncate(length)) | 0x80);
    try stored.append(gpa, @intCast(length));
    var at: usize = 0;
    while (at < body.len) : (at += snappy_block) {
        const literal = body[at..@min(at + snappy_block, body.len)];
        try stored.append(gpa, 61 << 2);
        try stored.appendSlice(gpa, std.mem.asBytes(&@as(u16, @intCast(literal.len - 1))));
        try stored.appendSlice(gpa, literal);
    }
    // The header: type DATA_PAGE, the two sizes, then num_values, PLAIN values, and RLE levels.
    var bytes: std.ArrayList(u8) = .empty;
    errdefer bytes.deinit(gpa);
    try bytes.appendSlice(gpa, &.{ 0x15, 0x00, 0x15 });
    try appendSize(&bytes, body.len);
    try bytes.append(gpa, 0x15);
    try appendSize(&bytes, stored.items.len);
    try bytes.appendSlice(gpa, &.{ 0x2c, 0x15 });
    try appendSize(&bytes, values);
    try bytes.appendSlice(gpa, &.{ 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00 });
    try bytes.appendSlice(gpa, stored.items);
    return bytes.toOwnedSlice(gpa);
}

test "[edge] - [data page]: the bytes after the values of a large Snappy page may start in one block and end in the next" {
    const zeros: [9]u8 = @splat(0);
    // The values end shortly before the end of a block, or with it.
    for ([_]usize{ 4 * snappy_block - 8, 4 * snappy_block - 4, 4 * snappy_block, 5 * snappy_block - 4 }) |size| {
        for ([_][]const u8{ "", zeros[0..8], zeros[0..7] ++ .{1}, .{1} ++ zeros[0..7], zeros[0..7], zeros[0..9] }, 0..) |tail, k| {
            var body: std.ArrayList(u8) = .empty;
            defer body.deinit(gpa);
            for (0..size / 4) |i| try body.appendSlice(gpa, std.mem.asBytes(&@as(i32, @intCast(i))));
            try body.appendSlice(gpa, tail);
            const bytes = try literalPage(body.items, size / 4);
            defer gpa.free(bytes);
            var reader = try openChunk(gpa, bytes, int32_column, @intCast(size / 4), .snappy, .{});
            defer reader.deinit();
            if (k < 2) {
                var batch = try reader.readColumn(gpa, 0, 0, .{ .layout = .dense });
                defer batch.deinit(gpa);
                try std.testing.expectEqualSlices(u8, body.items[0..size], batch.value_bytes.items);
            } else try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{ .layout = .dense }));
        }
    }
}

test "[edge] - [column cursor]: values that a view reads in place stay when the end of their page is read" {
    // The padding of the page lies past the block that its last values fill.
    const width = 16;
    var body: std.ArrayList(u8) = .empty;
    defer body.deinit(gpa);
    for (0..4 * snappy_block / 4) |i| try body.appendSlice(gpa, std.mem.asBytes(&@as(u32, @intCast(i))));
    const values = body.items.len / width;
    try body.appendNTimes(gpa, 0, 8);
    const bytes = try literalPage(body.items, values);
    defer gpa.free(bytes);
    var reader = try openChunk(gpa, bytes, .{ .node = 0, .path = &.{"v"}, .physical_type = .fixed_len_byte_array, .type_length = width, .max_definition_level = 0, .max_repetition_level = 0, .element_definition_level = 0 }, @intCast(values), .snappy, .{});
    defer reader.deinit();
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{});
    defer cursor.deinit();
    var row: usize = 0;
    while (try cursor.next()) |view| {
        try std.testing.expectEqualSlices(u8, body.items[row * width ..][0 .. view.len * width], view.batch.valueBytes()[view.offset * width ..][0 .. view.len * width]);
        row += view.len;
    }
    try std.testing.expectEqual(values, row);
}

test "[unit] - [columns]: a file of fastparquet, which pads its pages, reads whole" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.fastparquet, .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 2), reader.metadata.row_groups.len);
    var ids = try reader.readColumn(gpa, 0, 0, .{});
    defer ids.deinit(gpa);
    try support.expectValues(i64, &.{ 1, 2, 3 }, try ids.values(i64));
    var counts = try reader.readColumn(gpa, 1, 1, .{ .layout = .dense });
    defer counts.deinit(gpa);
    try support.expectValues(i64, &.{ 50, 0 }, try counts.values(i64));
    var ratios = try reader.readColumn(gpa, 1, 2, .{});
    defer ratios.deinit(gpa);
    try support.expectValues(f64, &.{ 3.5, 4.5, 0.0 }, try ratios.values(f64));
    var names = try reader.readColumn(gpa, 0, 4, .{ .layout = .spaced });
    defer names.deinit(gpa);
    for ([_]?[]const u8{ "a", null, "ccc" }, 0..) |expected, row| {
        try std.testing.expectEqual(expected == null, names.isNull(row));
        if (expected) |text| try std.testing.expectEqualStrings(text, names.byteArray(row));
    }
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{});
    defer stream.deinit();
    var rows: usize = 0;
    while (try stream.next()) |batch| rows += batch.rows;
    try std.testing.expectEqual(@as(usize, 6), rows);
}

test "[failure] - [data page]: a BYTE_STREAM_SPLIT section of another length than its values is corrupt" {
    // A required INT32 v1 page of three values: type DATA_PAGE, sizes 12, num_values 3,
    // BYTE_STREAM_SPLIT values, RLE levels. The value count is the byte at `count_at`.
    var bytes = [_]u8{ 0x15, 0x00, 0x15, 0x18, 0x15, 0x18, 0x2c, 0x15, 0x06, 0x15, 0x12, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    const count_at = 8;
    {
        var reader = try openChunk(gpa, &bytes, int32_column, 3, .uncompressed, .{});
        defer reader.deinit();
        var batch = try reader.readColumn(gpa, 0, 0, .{});
        defer batch.deinit(gpa);
        try support.expectValues(i32, &.{ 1, 2, 3 }, try batch.values(i32));
    }
    for ([_]u8{ 2, 4 }) |count| {
        bytes[count_at] = count * 2;
        var reader = try openChunk(gpa, &bytes, int32_column, count, .uncompressed, .{});
        defer reader.deinit();
        try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{}));
    }
}

test "[unit] - [columns]: a page header with a long bound is read, and refused past the header limit" {
    // The data page's statistics carry a 70000-byte binary, as a writer that does not
    // shorten the bounds of long text stores them. Whole-column reads and cursors apply
    // the same limit.
    var chunk: std.ArrayList(u8) = .empty;
    defer chunk.deinit(gpa);
    // type DATA_PAGE, sizes 4 and 4, data_page_header { num_values 1, PLAIN, RLE, RLE,
    // statistics { max: binary of 70000 bytes } }; the 70000-byte length is varint f0 a2 04.
    // The payload is one INT32 value, 1.
    try chunk.appendSlice(gpa, &.{ 0x15, 0x00, 0x15, 0x08, 0x15, 0x08, 0x2c, 0x15, 0x02, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x1c, 0x18, 0xf0, 0xa2, 0x04 });
    try chunk.appendNTimes(gpa, 'x', 70_000);
    try chunk.appendSlice(gpa, &.{ 0x00, 0x00, 0x00, 1, 0, 0, 0 });
    var reader = try openChunk(gpa, chunk.items, int32_column, 1, .uncompressed, .{});
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try support.expectValues(i32, &.{1}, try batch.values(i32));
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 4096, .max_output_bytes = 1024 * 1024 });
    defer cursor.deinit();
    try support.expectValues(i32, &.{1}, try (try cursor.next()).?.values(i32));
    reader.options.max_header_bytes = 64 * 1024;
    try std.testing.expectError(error.HeaderTooLarge, reader.readColumn(gpa, 0, 0, .{}));
    cursor.options.max_header_bytes = 64 * 1024;
    cursor.rewind();
    try std.testing.expectError(error.HeaderTooLarge, cursor.next());
}

test "[failure] - [columns]: a page that starts at its chunk's declared end is not read" {
    // A complete v1 data page, but the chunk declares zero bytes, so the page
    // starts at the declared end and is not read.
    const bytes = [_]u8{ 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x15, 0x01, 0x1c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 'a', 'b', 'c' };
    var reader = try openChunk(gpa, &bytes, int32_column, 2, .uncompressed, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[0].total_compressed_size = 0;
    try std.testing.expectError(error.Truncated, reader.readColumn(gpa, 0, 0, .{}));
}

test "[failure] - [columns]: a repeated chunk that starts inside a record is corrupt" {
    // A repeated INT32 leaf of two values, both at definition level 1. The first
    // chunk's repetition levels are 1, 1, so it starts inside a record; the second
    // chunk's are 0, 0, two records of one value each.
    const repeated: zparq.metadata.Column = .{ .node = 0, .path = &.{"x"}, .physical_type = .int32, .type_length = 0, .max_definition_level = 1, .max_repetition_level = 1, .element_definition_level = 1, .list_definition_levels = &.{1} };
    // A v1 page: its header gives the body size (20), two values, PLAIN, and RLE levels.
    // The body is the repetition levels, the definition levels, then 1 and 2.
    const starts_inside = [_]u8{ 0x15, 0x00, 0x15, 0x28, 0x15, 0x28, 0x2c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 2, 0, 0, 0, 4, 1, 2, 0, 0, 0, 4, 1, 1, 0, 0, 0, 2, 0, 0, 0 };
    var bad = try openChunk(gpa, &starts_inside, repeated, 2, .uncompressed, .{});
    defer bad.deinit();
    try std.testing.expectError(error.CorruptPage, bad.readColumn(gpa, 0, 0, .{}));

    const starts_records = [_]u8{ 0x15, 0x00, 0x15, 0x28, 0x15, 0x28, 0x2c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 2, 0, 0, 0, 4, 0, 2, 0, 0, 0, 4, 1, 1, 0, 0, 0, 2, 0, 0, 0 };
    var good = try openChunk(gpa, &starts_records, repeated, 2, .uncompressed, .{});
    defer good.deinit();
    var batch = try good.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try support.expectValues(i32, &.{ 1, 2 }, try batch.values(i32));
    try std.testing.expectEqualSlices(u16, &.{ 0, 0 }, batch.rep_levels.items);
    try std.testing.expectEqual(@as(usize, 2), batch.rowCount());
}

/// Appends a v1 PLAIN page of entries without a value. Each level section is one
/// bit-packed group, which holds up to 8 levels of 2 bits.
fn appendLevelsPage(chunk: *std.ArrayList(u8), repetition: []const u2, definition: []const u2) !void {
    // The header: 14 bytes of body, the entries, PLAIN, and RLE levels.
    const entries: u8 = @intCast(2 * repetition.len);
    try chunk.appendSlice(gpa, &.{ 0x15, 0x00, 0x15, 0x1c, 0x15, 0x1c, 0x2c, 0x15, entries, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00 });
    for ([_][]const u2{ repetition, definition }) |levels| {
        var group: [2]u8 = @splat(0);
        for (levels, 0..) |level, i| group[i / 4] |= @as(u8, level) << @intCast(2 * (i % 4));
        try chunk.appendSlice(gpa, &.{ 3, 0, 0, 0, 0x03, group[0], group[1] });
    }
}

test "[failure] - [columns]: an entry that adds to a list no element started is corrupt" {
    // repeated group a { repeated group b { optional int32 x } }: an entry with an
    // element of `a` has definition level 1 or more, and one with an element of `b` 2.
    const column: zparq.metadata.Column = .{ .node = 0, .path = &.{ "a", "b", "x" }, .physical_type = .int32, .type_length = 0, .max_definition_level = 3, .max_repetition_level = 2, .element_definition_level = 2, .list_definition_levels = &.{ 1, 2 } };
    const Case = struct { repetition: []const u2, definition: []const u2, valid: bool };
    for ([_]Case{
        .{ .repetition = &.{ 0, 1, 1, 0, 0 }, .definition = &.{ 1, 1, 2, 0, 0 }, .valid = true },
        .{ .repetition = &.{ 0, 2, 1, 2 }, .definition = &.{ 2, 2, 2, 2 }, .valid = true },
        // The entry before has no element of `a`; then the entry itself has none.
        .{ .repetition = &.{ 0, 1 }, .definition = &.{ 0, 2 }, .valid = false },
        .{ .repetition = &.{ 0, 1 }, .definition = &.{ 2, 0 }, .valid = false },
        // The same for `b`, inside an element of `a`.
        .{ .repetition = &.{ 0, 1, 2 }, .definition = &.{ 2, 1, 2 }, .valid = false },
        .{ .repetition = &.{ 0, 0, 2 }, .definition = &.{ 0, 2, 1 }, .valid = false },
    }) |case| {
        // All the entries in one page, then one page for each.
        for ([_]usize{ case.repetition.len, 1 }) |per_page| {
            var chunk: std.ArrayList(u8) = .empty;
            defer chunk.deinit(gpa);
            var at: usize = 0;
            while (at < case.repetition.len) : (at += per_page) {
                try appendLevelsPage(&chunk, case.repetition[at..][0..per_page], case.definition[at..][0..per_page]);
            }
            var reader = try openChunk(gpa, chunk.items, column, @intCast(case.repetition.len), .uncompressed, .{});
            defer reader.deinit();
            reader.metadata.row_groups[0].num_rows = @intCast(std.mem.countScalar(u2, case.repetition, 0));
            var batch: zparq.ColumnChunk = .{};
            defer batch.deinit(gpa);
            const result = reader.readColumnInto(gpa, 0, 0, .{}, &batch);
            if (case.valid) try result else try std.testing.expectError(error.CorruptPage, result);
        }
    }
}

/// An INDEX_PAGE header with a 4-byte body, as written before a page's values.
const index_page = [_]u8{
    0x15, 0x02, // type: INDEX_PAGE
    0x15, 0x08, // uncompressed_page_size: 4
    0x15, 0x08, // compressed_page_size: 4
    0x3c, 0x00, // index_page_header: an empty struct
    0x00, // end of the PageHeader
    0xde, 0xad, 0xbe, 0xef, // the index page's body
};

test "[integration] - [columns]: skips an index page between data pages and keeps the row count" {
    // The last chunk of flat_plain.parquet is one data page of 8 values. The
    // file gets an index page after that page and a copy of the page after
    // the index page, and the chunk is declared 16 values long. Reading it
    // must return the 8 values twice and never decode the index page's body.
    const column = 6;
    var original = try zparq.openBuffer(gpa, flat_plain, .{});
    defer original.deinit();
    const start: usize = @intCast(original.metadata.row_groups[0].columns[column].data_page_offset);
    const size: usize = @intCast(original.metadata.row_groups[0].columns[column].total_compressed_size);
    var values = try original.readColumn(gpa, 0, column, .{});
    defer values.deinit(gpa);
    const end = start + size;

    var file: std.ArrayList(u8) = .empty;
    defer file.deinit(gpa);
    try file.appendSlice(gpa, flat_plain[0..end]);
    try file.appendSlice(gpa, &index_page);
    try file.appendSlice(gpa, flat_plain[start..end]);
    try file.appendSlice(gpa, flat_plain[end..]);

    var reader = try zparq.openBuffer(gpa, file.items, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].num_rows = 16;
    reader.metadata.row_groups[0].columns[column].num_values = 16;
    reader.metadata.row_groups[0].columns[column].total_compressed_size = @intCast(2 * size + index_page.len);
    var batch = try reader.readColumn(gpa, 0, column, .{});
    defer batch.deinit(gpa);

    try std.testing.expectEqual(@as(usize, 16), batch.rowCount());
    try std.testing.expectEqual(2 * values.null_entries, batch.null_entries);
    for (0..16) |i| {
        try std.testing.expectEqual(values.isNull(i % 8), batch.isNull(i));
        if (!batch.isNull(i)) try std.testing.expectEqualStrings(values.byteArray(i % 8), batch.byteArray(i));
    }
}

test "[integration] - [columns]: an index page after a chunk's last values ends the chunk" {
    // The chunk of flat_plain.parquet's last column holds its 8 values, then an
    // index page. The chunk is declared to end after the index page, and the
    // read returns exactly the 8 values.
    const column = 6;
    var original = try zparq.openBuffer(gpa, flat_plain, .{});
    defer original.deinit();
    const start: usize = @intCast(original.metadata.row_groups[0].columns[column].data_page_offset);
    const size: usize = @intCast(original.metadata.row_groups[0].columns[column].total_compressed_size);
    var values = try original.readColumn(gpa, 0, column, .{});
    defer values.deinit(gpa);
    const end = start + size;

    var file: std.ArrayList(u8) = .empty;
    defer file.deinit(gpa);
    try file.appendSlice(gpa, flat_plain[0..end]);
    try file.appendSlice(gpa, &index_page);
    try file.appendSlice(gpa, flat_plain[end..]);

    var reader = try zparq.openBuffer(gpa, file.items, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[column].total_compressed_size = @intCast(size + index_page.len);
    var batch = try reader.readColumn(gpa, 0, column, .{});
    defer batch.deinit(gpa);

    try std.testing.expectEqual(values.rowCount(), batch.rowCount());
    try std.testing.expectEqual(values.null_entries, batch.null_entries);
    for (0..batch.rowCount()) |i| {
        try std.testing.expectEqual(values.isNull(i), batch.isNull(i));
        if (!batch.isNull(i)) try std.testing.expectEqualStrings(values.byteArray(i), batch.byteArray(i));
    }
}

test "[integration] - [columns]: an index page before the first data page is skipped by both readers" {
    // The chunk of flat_plain.parquet's last column is one data page of 8 values, and
    // it is the last chunk of the file. The index page goes in front of that page,
    // inside the chunk's declared size. Whole reads and cursors must both return the
    // values of the unspliced file.
    const column = 6;
    var original = try zparq.openBuffer(gpa, flat_plain, .{});
    defer original.deinit();
    const start: usize = @intCast(original.metadata.row_groups[0].columns[column].data_page_offset);
    const size: usize = @intCast(original.metadata.row_groups[0].columns[column].total_compressed_size);
    var expected = try original.readColumn(gpa, 0, column, .{});
    defer expected.deinit(gpa);

    var file: std.ArrayList(u8) = .empty;
    defer file.deinit(gpa);
    try file.appendSlice(gpa, flat_plain[0..start]);
    try file.appendSlice(gpa, &index_page);
    try file.appendSlice(gpa, flat_plain[start..]);

    var reader = try zparq.openBuffer(gpa, file.items, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[column].total_compressed_size = @intCast(size + index_page.len);
    var batch = try reader.readColumn(gpa, 0, column, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqual(expected.rowCount(), batch.rowCount());
    try std.testing.expectEqual(expected.null_entries, batch.null_entries);
    for (0..batch.rowCount()) |i| {
        try std.testing.expectEqual(expected.isNull(i), batch.isNull(i));
        if (!batch.isNull(i)) try std.testing.expectEqualStrings(expected.byteArray(i), batch.byteArray(i));
    }

    var cursor = try zparq.ColumnCursor.init(&reader, 0, column, .{ .max_rows = 3 });
    defer cursor.deinit();
    var offset: usize = 0;
    while (try cursor.next()) |view| {
        for (0..view.len) |i| {
            try std.testing.expectEqual(expected.isNull(offset + i), view.isNull(i));
            if (!view.isNull(i)) try std.testing.expectEqualStrings(expected.byteArray(offset + i), view.byteArray(i));
        }
        offset += view.len;
    }
    try std.testing.expectEqual(expected.rowCount(), offset);
}

/// Flips each byte of `file[first..last]`, a range of its pages, in turn and
/// reads every column of the damaged copy whole and through a cursor, and every
/// record as record batches. Each read must end in values or a named error; the
/// testing allocator fails the test on a leaked byte. The footer is never
/// damaged, so one reader, its cursors, and its record stream serve every
/// flip, rewound before each read.
fn damagePageBytes(file: []const u8, first: usize, last: usize) !void {
    const damaged = try gpa.dupe(u8, file);
    defer gpa.free(damaged);
    var reader = try zparq.openBuffer(gpa, damaged, .{});
    defer reader.deinit();
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(gpa);
    var cursors: std.ArrayList(zparq.ColumnCursor) = .empty;
    defer {
        for (cursors.items) |*cursor| cursor.deinit();
        cursors.deinit(gpa);
    }
    for (0..reader.metadata.row_groups.len) |group| {
        for (0..reader.metadata.columns.len) |column| {
            const cursor = zparq.ColumnCursor.init(&reader, group, column, .{ .max_rows = 3 }) catch continue;
            try cursors.append(gpa, cursor);
        }
    }
    var records = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = 3 });
    defer records.deinit();
    for (first..last) |offset| {
        damaged[offset] ^= 0x5a;
        defer damaged[offset] = file[offset];
        for (0..reader.metadata.row_groups.len) |group| {
            for (0..reader.metadata.columns.len) |column| reader.readColumnInto(gpa, group, column, .{}, &batch) catch {};
        }
        for (cursors.items) |*cursor| {
            cursor.rewind();
            while (cursor.next() catch null) |_| {}
        }
        records.rewind();
        while (records.next() catch null) |_| {}
    }
}

/// The byte range of `file`'s pages: from the leading magic to the footer.
fn pageBytes(file: []const u8) struct { first: usize, last: usize } {
    const footer_len = std.mem.readInt(u32, file[file.len - 8 ..][0..4], .little);
    return .{ .first = 4, .last = file.len - 8 - footer_len };
}

/// Flips every page byte of `file` in part `part` of `parts` equal parts.
fn damagePagePart(file: []const u8, part: usize, parts: usize) !void {
    const range = pageBytes(file);
    const size = range.last - range.first;
    try damagePageBytes(file, range.first + size * part / parts, range.first + size * (part + 1) / parts);
}

test "[failure] - [damaged pages]: every flipped byte of the small nested files' pages reads values or a named error" {
    try damagePagePart(nested, 0, 1);
    try damagePagePart(support.fixtures.nested_strings, 0, 1);
    try damagePagePart(support.fixtures.struct_list, 0, 1);
    try damagePagePart(support.fixtures.plain_crc, 0, 1);
}

test "[failure] - [damaged pages]: every flipped byte of flat_plain's first pages reads values or a named error" {
    try damagePagePart(flat_plain, 0, 2);
}

test "[failure] - [damaged pages]: every flipped byte of flat_plain's last pages reads values or a named error" {
    try damagePagePart(flat_plain, 1, 2);
}

test "[failure] - [damaged pages]: every flipped byte of snappy_v1's first pages reads values or a named error" {
    try damagePagePart(support.fixtures.snappy_v1, 0, 2);
}

test "[failure] - [damaged pages]: every flipped byte of snappy_v1's last pages reads values or a named error" {
    try damagePagePart(support.fixtures.snappy_v1, 1, 2);
}

const PageSeed = struct { file: []const u8 };

fn damagePages(seed: PageSeed, smith: *std.testing.Smith) anyerror!void {
    var copy: [nested.len]u8 = undefined;
    const file = copy[0..seed.file.len];
    @memcpy(file, seed.file);
    for (0..smith.valueRangeAtMost(u8, 0, 4)) |_| {
        file[smith.valueRangeLessThan(u32, 0, @intCast(file.len))] = smith.value(u8);
    }
    var reader = zparq.openBuffer(gpa, file, .{}) catch return;
    defer reader.deinit();
    for (0..reader.metadata.row_groups.len) |group| {
        for (0..reader.metadata.columns.len) |column| {
            var batch = reader.readColumn(gpa, group, column, .{}) catch continue;
            batch.deinit(gpa);
            var cursor = zparq.ColumnCursor.init(&reader, group, column, .{ .max_rows = 64, .max_output_bytes = 1 << 16 }) catch continue;
            defer cursor.deinit();
            while (cursor.next() catch null) |_| {}
        }
    }
}

test "[fuzz] - [page reader]: damaged pages read values or a named error without a crash" {
    try std.testing.fuzz(PageSeed{ .file = nested }, damagePages, .{
        .corpus = &.{ "", "\x00\x00\x00\x00\x00\x00", "\x7f\xff\x01\x80" },
    });
}

/// A file of eight required INT32 rows that alternate 1 and 2, in one chunk of a
/// dictionary page and a data page, with page checksums and no page index.
fn dictionaryChunkFile() !std.Io.Writer.Allocating {
    var values: zparq.ColumnChunk = .{ .physical_type = .int32, .len = 8, .value_count = 8, .row_count = 8 };
    defer values.deinit(gpa);
    try values.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i32{ 1, 2, 1, 2, 1, 2, 1, 2 }));
    var out: std.Io.Writer.Allocating = .init(gpa);
    errdefer out.deinit();
    var writer = try zparq.writer.Writer.init(gpa, &out.writer, &.{.{ .name = "v", .physical_type = .int32, .nullable = false }}, .{ .compression = .uncompressed, .dictionary = .all, .page_index = false });
    defer writer.deinit();
    try writer.beginRowGroup(8);
    try writer.appendColumn(.{ .batch = &values, .offset = 0, .len = 8 });
    try writer.endColumn();
    try writer.finish();
    return out;
}

test "[failure] - [dictionary page]: a second dictionary page in a chunk is corrupt" {
    var out = try dictionaryChunkFile();
    defer out.deinit();
    const file = out.written();
    var original = try zparq.openBuffer(gpa, file, .{});
    defer original.deinit();
    const chunk = original.metadata.row_groups[0].columns[0];
    const dictionary: usize = @intCast(chunk.dictionary_page_offset.?);
    const data: usize = @intCast(chunk.data_page_offset);
    var expected = try original.readColumn(gpa, 0, 0, .{});
    defer expected.deinit(gpa);
    try support.expectValues(i32, &.{ 1, 2, 1, 2, 1, 2, 1, 2 }, try expected.values(i32));

    // The dictionary page twice, then the data page; the chunk is declared to hold both.
    var spliced: std.ArrayList(u8) = .empty;
    defer spliced.deinit(gpa);
    try spliced.appendSlice(gpa, file[0..data]);
    try spliced.appendSlice(gpa, file[dictionary..data]);
    try spliced.appendSlice(gpa, file[data..]);
    var reader = try zparq.openBuffer(gpa, spliced.items, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[0].total_compressed_size += @intCast(data - dictionary);
    reader.metadata.row_groups[0].columns[0].data_page_offset += @intCast(data - dictionary);
    try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{}));
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{});
    defer cursor.deinit();
    try std.testing.expectError(error.CorruptPage, cursor.next());
}

test "[failure] - [dictionary page]: a dictionary page whose checksum fails is refused, unless checks are off" {
    var out = try dictionaryChunkFile();
    defer out.deinit();
    const file = try gpa.dupe(u8, out.written());
    defer gpa.free(file);
    var original = try zparq.openBuffer(gpa, file, .{});
    const data: usize = @intCast(original.metadata.row_groups[0].columns[0].data_page_offset);
    original.deinit();
    // The last byte of the dictionary page is the last byte of its entries; 3
    // becomes the high byte of entry 2, which then reads 0x03000002.
    file[data - 1] ^= 0x03;
    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    try std.testing.expectError(error.PageChecksumMismatch, reader.readColumn(gpa, 0, 0, .{}));
    var unchecked = try zparq.openBuffer(gpa, file, .{ .verify_checksums = false });
    defer unchecked.deinit();
    var batch = try unchecked.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try support.expectValues(i32, &.{ 1, 0x03000002, 1, 0x03000002, 1, 0x03000002, 1, 0x03000002 }, try batch.values(i32));
}
