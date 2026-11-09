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

fn expectValidity(batch: *const zparq.Batch, expected: []const bool) !void {
    try std.testing.expectEqual(expected.len, batch.len);
    var nulls: usize = 0;
    for (expected, 0..) |present, i| {
        try std.testing.expectEqual(!present, batch.isNull(i));
        nulls += @intFromBool(!present);
    }
    try std.testing.expectEqual(nulls, batch.null_count);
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
        try std.testing.expectEqual(@as(usize, 0), batch.null_count);
        try std.testing.expectEqualSlices(i32, &.{ 1, -2, 3, -4, 5, -6, 7, -8 }, try batch.values(i32));
        try std.testing.expectError(error.TypeMismatch, batch.values(i64));
    }
    {
        var batch = try reader.readColumn(gpa, 0, 2, .{});
        defer batch.deinit(gpa);
        try expectValidity(&batch, &.{ true, false, true, true, false, true, true, true });
        try std.testing.expectEqualSlices(i64, &.{ 10, 0, -30, 40, 0, 1 << 62, std.math.minInt(i64), 0 }, try batch.values(i64));
    }
    {
        var batch = try reader.readColumn(gpa, 0, 3, .{});
        defer batch.deinit(gpa);
        try expectValidity(&batch, &.{ true, true, true, false, true, true, true, true });
        const values = try batch.values(f32);
        try std.testing.expectEqualSlices(f32, &.{ 0.5, 1.5, -2.25, 0, 4.0, 5.5 }, values[0..6]);
        try std.testing.expect(std.math.isPositiveInf(values[6]));
        try std.testing.expect(std.math.signbit(values[7]) and values[7] == 0);
    }
    {
        var batch = try reader.readColumn(gpa, 0, 4, .{});
        defer batch.deinit(gpa);
        try expectValidity(&batch, &.{ true, false, true, true, false, true, true, true });
        const values = try batch.values(f64);
        try std.testing.expectEqualSlices(f64, &.{ 1.0, 0, 3.25, -4.5, 0, 6.0, 7.75 }, values[0..7]);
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

test "[integration] - [plain columns]: preserves physical values and nulls in uncompressed and Snappy pages" {
    for ([_][]const u8{ flat_plain, snappy_v1, snappy_v2 }) |bytes| try expectFlatColumns(bytes);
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
            try std.testing.expectEqualSlices(i64, &.{ 10, 0, -30, 40, 0, 1 << 62, std.math.minInt(i64), 0 }, try batch.values(i64));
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
        try std.testing.expectEqualSlices(i64, &want, try batch.values(i64));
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
        try std.testing.expectEqual(@as(usize, 64), batch.null_count);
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
    try std.testing.expectEqual(@as(usize, 2), batch.null_count);
    try std.testing.expectEqualSlices(i64, &.{ 10, -30, 40, 1 << 62, std.math.minInt(i64), 0 }, try batch.values(i64));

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
    try std.testing.expectEqual(@as(usize, 3), batch.null_count);
    try std.testing.expectEqualSlices(u16, &.{ 3, 3, 0, 1, 3, 2, 3 }, batch.definitionLevels().?);
    try std.testing.expectEqualSlices(u16, &.{ 0, 1, 0, 0, 0, 1, 1 }, batch.repetitionLevels().?);
    try std.testing.expectEqualSlices(i32, &.{ 1, 2, 3, 0, 4 }, try batch.values(i32));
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
    try std.testing.expectEqualSlices(i32, &.{ 1, 2, 3, 4 }, try batch.values(i32));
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
    try std.testing.expectEqualSlices(f64, &.{ 1.0, 0, 3.0, 0 }, try x.values(f64));
    try std.testing.expectEqual(@as(?[]const u16, null), x.repetitionLevels());

    var y = try reader.readColumn(gpa, 0, 2, .{});
    defer y.deinit(gpa);
    try std.testing.expectEqualSlices(u16, &.{ 1, 0, 2, 2 }, y.definitionLevels().?);
    try std.testing.expectEqualSlices(f64, &.{ 0, 0, 4.0, 6.0 }, try y.values(f64));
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
    try std.testing.expectEqualSlices(i32, &.{ 1, -2, 3, -4, 5, -6, 7, -8 }, try batch.values(i32));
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
    try std.testing.expectError(error.InvalidMetadata, zparq.readRowGroupColumns(gpa, &reader, 0, &.{1}));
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
    try std.testing.expectEqual(@as(usize, 2), batch.null_count);
}

/// Opens `bytes` with `options` and reads every column of every row group
/// into one reused batch.
fn readEveryColumn(allocator: std.mem.Allocator, bytes: []const u8, options: zparq.Options) !void {
    var reader = try zparq.openBuffer(allocator, bytes, options);
    defer reader.deinit();
    var batch: zparq.Batch = .{};
    defer batch.deinit(allocator);
    for (0..reader.metadata.row_groups.len) |group| {
        for (0..reader.metadata.columns.len) |column| {
            try reader.readColumnInto(allocator, group, column, .{}, &batch);
        }
    }
}

test "[failure] - [columns]: budgeted decoding preserves allocation errors and cleanup" {
    const budget: zparq.Options = .{ .max_decode_bytes = 16 * 1024 };
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, flat_plain), budget });
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, dictionary_v2), budget });
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, snappy_v1), budget });
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, snappy_v2), budget });
}

test "[failure] - [Snappy columns]: honors page and decode limits" {
    // Six INT64 values occupy 48 bytes; the prefixed definition levels occupy six.
    var reader = try zparq.openBuffer(gpa, snappy_v1, .{ .max_page_bytes = 53 });
    defer reader.deinit();
    try std.testing.expectError(error.PageTooLarge, reader.readColumn(gpa, 0, 2, .{}));
    reader.options.max_page_bytes = 54;
    reader.options.max_decode_bytes = 256;
    try std.testing.expectError(error.DecodeTooLarge, reader.readColumn(gpa, 0, 2, .{}));
    reader.options.max_decode_bytes = 4096;
    var batch = try reader.readColumn(gpa, 0, 2, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqualSlices(i64, &.{ 10, 0, -30, 40, 0, 1 << 62, std.math.minInt(i64), 0 }, try batch.values(i64));
}

test "[integration] - [columns]: dictionary v2 pages preserve nulls across row groups" {
    var reader = try zparq.openBuffer(gpa, dictionary_v2, .{ .max_decode_bytes = 16 * 1024 });
    defer reader.deinit();
    var batch: zparq.Batch = .{};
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
        try std.testing.expectEqualSlices(i64, spaced_values, try batch.values(i64));
        try std.testing.expectEqual(spaced_values.len - dense_values.len, batch.null_count);
        if (group < 2) try std.testing.expect(batch.isNull(1));
        try reader.readColumnInto(gpa, group, 0, .{ .layout = .dense }, &batch);
        try std.testing.expectEqualSlices(i64, dense_values, try batch.values(i64));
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
    var batch: zparq.Batch = .{};
    defer batch.deinit(gpa);
    const last: usize = blk: {
        var reader = try zparq.openBuffer(gpa, &bytes, .{});
        defer reader.deinit();
        const chunk = reader.metadata.row_groups[0].columns[0];
        try reader.readColumnInto(gpa, 0, 0, .{}, &batch);
        try std.testing.expectEqualSlices(i32, &.{ 1, 2, 3 }, try batch.values(i32));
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
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, flat_plain), zparq.Options{} });
    try std.testing.checkAllAllocationFailures(gpa, readEveryColumn, .{ @as([]const u8, nested), zparq.Options{} });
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
