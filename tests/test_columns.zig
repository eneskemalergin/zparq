//! Columns read whole, from memory and from files, sound and damaged. The expected values of a
//! fixture are those that `tools/fixtures.py` gave PyArrow or DuckDB to write.
//!
//! Several tests build a page by hand. Its header states, in Thrift's compact protocol, the type of
//! the page, its two sizes, the number of values, and the encodings of values and levels. A body
//! begins with the level sections.
//!
//! Damaged pages are read whole, by cursors, and as records. Each read has to end in values or in a
//! named error, and the testing allocator finds what is left behind.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("support.zig");

const flat_plain = support.fixtures.flat_plain;
const nested = support.fixtures.nested;
const dictionary_v2 = support.fixtures.dictionary_v2;
const plain_crc = support.fixtures.plain_crc;
const snappy_v1 = support.fixtures.snappy_v1;
const snappy_v2 = support.fixtures.snappy_v2;

const Table = support.Table;
const gpa = std.testing.allocator;

fn flatTable(arena: std.mem.Allocator) !Table {
    return .of(arena, .{
        &[_]?bool{ true, null, false, true, null, false, true, true },
        &[_]?i32{ 1, -2, 3, -4, 5, -6, 7, -8 },
        &[_]?i64{ 10, null, -30, 40, null, 1 << 62, std.math.minInt(i64), 0 },
        &[_]?f32{ 0.5, 1.5, -2.25, null, 4.0, 5.5, std.math.inf(f32), -0.0 },
        &[_]?f64{ 1.0, null, 3.25, -4.5, null, 6.0, 7.75, std.math.nan(f64) },
        &[_]?[]const u8{ "a", null, "", "hello", null, "zz", "été", comptime support.repeat("x", 40) },
        &[_]?[4]u8{ "abcd".*, "efgh".*, null, "ijkl".*, "mnop".*, null, "qrst".*, "uvwx".* },
    });
}

test "[failure] - [columns]: the comparison finds a moved null, a changed value, and a missing row" {
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    const column = 2;
    const rows_1_and_2 = 0b110;
    var expected = try reader.readColumn(gpa, 0, column, .{});
    defer expected.deinit(gpa);
    var changed = try reader.readColumn(gpa, 0, column, .{});
    defer changed.deinit(gpa);
    try std.testing.expectEqual(@as(?usize, null), try support.firstDifference(support.whole(&expected), support.whole(&changed)));
    changed.validity_bits.items[0] ^= rows_1_and_2;
    try std.testing.expectEqual(@as(?usize, 1), try support.firstDifference(support.whole(&expected), support.whole(&changed)));
    changed.validity_bits.items[0] ^= rows_1_and_2;
    changed.value_bytes.items[0] ^= 1;
    try std.testing.expectEqual(@as(?usize, 0), try support.firstDifference(support.whole(&expected), support.whole(&changed)));
    changed.value_bytes.items[0] ^= 1;
    changed.len -= 1;
    try std.testing.expectEqual(@as(?usize, 7), try support.firstDifference(support.whole(&expected), support.whole(&changed)));
}

test "[integration] - [columns]: a table reads the same from every codec, encoding, and page version" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table = try flatTable(arena.allocator());
    inline for (.{ "flat_plain", "snappy_v1", "snappy_v2", "brotli_v1", "gzip_v1", "gzip_v2", "zstd_v1", "zstd_v2", "byte_stream_split", "delta_length_byte_array", "delta_byte_array", "delta_fixed" }) |name| {
        errdefer std.debug.print("in {s}\n", .{name});
        var reader = try zparq.openBuffer(gpa, @field(support.fixtures, name), .{});
        defer reader.deinit();
        try support.expectColumns(&reader, table.columns);
    }
    var reader = try zparq.openBuffer(gpa, support.fixtures.duckdb_flat_plain, .{});
    defer reader.deinit();
    for ([_]usize{ 0, 2, 5 }) |column| {
        var batch = try reader.readColumn(gpa, 0, column, .{});
        defer batch.deinit(gpa);
        try support.expectSameBatch(&table.columns[column], &batch);
    }
}

test "[regression] - [columns]: long columns and lists that DuckDB wrote read every value" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var numbers: [64]?i64 = undefined;
    var colors: [64]?[]const u8 = undefined;
    var tags: [82]?[]const u8 = undefined;
    var listed: usize = 0;
    for (&numbers, &colors, 0..) |*number, *color, i| {
        number.* = if (i % 5 == 2) null else @as(i64, @intCast(i)) * 7919 - 1000;
        color.* = if (i % 9 == 4) null else ([_][]const u8{ "red", "green", "blue", "amber" })[i % 4];
        if (i % 7 == 3 or i % 4 == 0) continue;
        tags[listed] = ([_][]const u8{ "t0", "t1", "t2" })[i % 3];
        tags[listed + 1] = null;
        listed += 2;
    }
    try std.testing.expectEqual(tags.len, listed);
    const table: Table = try .of(arena.allocator(), .{ &numbers, &colors });
    const elements = try support.columnOf(arena.allocator(), ?[]const u8, &tags);
    var reader = try zparq.openBuffer(gpa, support.fixtures.duckdb_nullable, .{});
    defer reader.deinit();
    try support.expectColumns(&reader, table.columns);
    var lists = try reader.readColumn(gpa, 0, 2, .{});
    defer lists.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 105), lists.len);
    try std.testing.expectEqual(@as(usize, 64), lists.nullCount());
    try support.expectSameSlots(support.slotsOf(&elements), support.slotsOf(&lists));
}

test "[integration] - [columns]: dense layout keeps only present values" {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const present: Table = try .of(arena.allocator(), .{ &[_]i64{ 10, -30, 40, 1 << 62, std.math.minInt(i64), 0 }, &[_][]const u8{ "a", "", "hello", "zz", "été", comptime support.repeat("x", 40) } });
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    for (present.columns, [_]usize{ 2, 5 }) |*expected, column| {
        var batch = try reader.readColumn(gpa, 0, column, .{ .layout = .dense });
        defer batch.deinit(gpa);
        try std.testing.expectEqual(@as(usize, 8), batch.len);
        try std.testing.expectEqual(@as(usize, 2), batch.nullCount());
        try support.expectSameSlots(support.slotsOf(expected), support.slotsOf(&batch));
        try std.testing.expectError(error.TypeMismatch, batch.values(i32));
    }
}

test "[integration] - [nested columns]: lists get one slot per element and row offsets" {
    var reader = try zparq.openBuffer(gpa, nested, .{});
    defer reader.deinit();

    var batch = try reader.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 7), batch.len);
    try std.testing.expectEqual(@as(usize, 4), batch.rowCount());
    try std.testing.expectEqual(@as(usize, 3), batch.nullCount());
    try std.testing.expectEqualSlices(u16, &.{ 3, 3, 0, 1, 3, 2, 3 }, batch.definitionLevels().?);
    try std.testing.expectEqualSlices(u16, &.{ 0, 1, 0, 0, 0, 1, 1 }, batch.repetitionLevels().?);
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const elements = try support.columnOf(arena.allocator(), ?i32, &.{ 1, 2, 3, null, 4 });
    try support.expectSameSlots(support.slotsOf(&elements), support.slotsOf(&batch));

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

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const points: Table = try .of(arena.allocator(), .{ &[_]?f64{ 1.0, null, 3.0, null }, &[_]?f64{ null, null, 4.0, 6.0 } });
    for (points.columns, [_][4]u16{ .{ 2, 0, 2, 1 }, .{ 1, 0, 2, 2 } }, 1..) |*expected, levels, column| {
        var batch = try reader.readColumn(gpa, 0, column, .{});
        defer batch.deinit(gpa);
        try support.expectSameSlots(support.slotsOf(expected), support.slotsOf(&batch));
        try std.testing.expectEqualSlices(u16, &levels, batch.definitionLevels().?);
        try std.testing.expectEqual(@as(?[]const u16, null), batch.repetitionLevels());
    }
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

fn snappyPage(rows: usize, random: std.Random, encoding: zparq.writer.IntegerEncoding, checksums: bool) ![]u8 {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const values = try arena.allocator().alloc(i64, rows);
    random.bytes(std.mem.sliceAsBytes(values));
    const table: Table = try .of(arena.allocator(), .{values});
    return table.file(.{ .compression = .snappy, .encodings = .{ .integer = encoding }, .max_page_rows = rows, .max_page_bytes = 1 << 24, .checksums = checksums }, Table.one_group);
}

test "[property] - [columns]: a large Snappy page reads from a file as from a buffer, damaged or not" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const rows = 40_000;
    const file_piece = 256 * 1024;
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
        try std.testing.expect(size > file_piece);
        var batch: zparq.ColumnChunk = .{};
        defer batch.deinit(gpa);
        var expected: zparq.ColumnChunk = .{};
        defer expected.deinit(gpa);
        for (0..12) |round| {
            const behind_the_header = 20 + 8 * round;
            const at = start + if (round < 6) behind_the_header else random.uintLessThan(usize, size - 100) + 100;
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

test "[property] - [columns]: a Snappy page too large to hold whole gives its values on every path" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    for ([_]struct { rows: usize, text: bool, dictionary: bool }{
        .{ .rows = 40_000, .text = false, .dictionary = false },
        .{ .rows = 4_000, .text = true, .dictionary = false },
        .{ .rows = 140_000, .text = false, .dictionary = true },
    }, 0..) |case, k| {
        var arena: std.heap.ArenaAllocator = .init(gpa);
        defer arena.deinit();
        const texts = try arena.allocator().alloc(?[]const u8, if (case.text) case.rows else 0);
        const numbers = try arena.allocator().alloc(i64, if (case.text) 0 else case.rows);
        const words = "a text whose parts come again and again, now and then with a number in it: ";
        const long = try arena.allocator().alloc(u8, 200_000);
        random.bytes(long);
        for (texts, 0..) |*text, row| {
            text.* = if (row % 5 == 3) null else if (row == 2_000) long else try std.fmt.allocPrint(arena.allocator(), "{s}{d}", .{ words[0..random.uintLessThan(usize, words.len)], random.int(u16) });
        }
        for (numbers, 0..) |*number, row| number.* = if (case.dictionary) @intCast(row * 7 % 33_000) else random.int(u20);
        const table: Table = if (case.text) try .of(arena.allocator(), .{texts}) else try .of(arena.allocator(), .{numbers});
        const bytes = try table.file(.{ .compression = .snappy, .dictionary = if (case.dictionary) .all else .off, .max_page_rows = case.rows, .max_page_bytes = 1 << 24, .checksums = k == 0 }, Table.one_group);
        defer gpa.free(bytes);

        try tmp.dir.writeFile(io, .{ .sub_path = "page.parquet", .data = bytes });
        const file = try tmp.dir.openFile(io, "page.parquet", .{});
        defer file.close(io);
        var from_buffer = try zparq.openBuffer(gpa, bytes, .{});
        defer from_buffer.deinit();
        try support.expectColumns(&from_buffer, table.columns);
        var from_file = try zparq.openFile(gpa, io, file, .{});
        defer from_file.deinit();
        try support.expectColumns(&from_file, table.columns);

        var cursor = try zparq.ColumnCursor.init(&from_file, 0, 0, .{});
        defer cursor.deinit();
        var row: usize = 0;
        while (try cursor.next()) |view| {
            try support.expectSameSlots(.{ .batch = &table.columns[0], .offset = row, .len = view.len }, view);
            row += view.len;
        }
        try std.testing.expectEqual(case.rows, row);
        var records = try zparq.RecordBatchReader.init(gpa, &from_file, .{});
        defer records.deinit();
        row = 0;
        while (try records.next()) |batch| {
            try support.expectSameSlots(.{ .batch = &table.columns[0], .offset = row, .len = batch.rows }, batch.columns[0]);
            row += batch.rows;
        }
        try std.testing.expectEqual(case.rows, row);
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
    const first = reader.metadata.row_groups[0].columns[0];
    try file.setLength(io, @intCast(first.data_page_offset + first.total_compressed_size));
    var batch = try reader.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try std.testing.expectError(error.Truncated, reader.readColumn(gpa, 0, 1, .{}));
}

const bytes_missing = 12;

test "[failure] - [columns]: a page that ends past its declared chunk end is refused on every path" {
    var reader = try zparq.openBuffer(gpa, nested, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[1].total_compressed_size -= bytes_missing;
    try std.testing.expectError(error.Truncated, reader.readColumn(gpa, 0, 1, .{}));
    try std.testing.expectError(error.Truncated, reader.readColumn(gpa, 0, 1, .{ .layout = .dense }));
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 1, .{ .max_rows = 4096, .max_output_bytes = 1024 * 1024 });
    defer cursor.deinit();
    try std.testing.expectError(error.Truncated, cursor.next());
}

test "[failure] - [columns]: a chunk of a row group with no rows refuses values on every path" {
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
    var reader = try zparq.openBuffer(gpa, flat_plain, .{});
    defer reader.deinit();
    const columns = reader.metadata.row_groups[0].columns;
    columns[0].total_compressed_size += columns[1].total_compressed_size;
    try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{}));
    var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 4096, .max_output_bytes = 1024 * 1024 });
    defer cursor.deinit();
    try std.testing.expectError(error.CorruptPage, cursor.next());
}

test "[integration] - [columns]: a parquet-mr 1.2.8 file may end a page in its padding" {
    var reader = try zparq.openBuffer(gpa, nested, .{});
    defer reader.deinit();
    reader.metadata.created_by = "parquet-mr version 1.2.8 (build 0fda28af84b9746396014ad6a415b90592a98b3b)";
    reader.metadata.row_groups[0].columns[1].total_compressed_size -= bytes_missing;
    var batch = try reader.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 4), batch.len);
    try std.testing.expectEqual(@as(usize, 2), batch.nullCount());
}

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
    const page_bytes = 6 * @sizeOf(i64) + 6;
    var reader = try zparq.openBuffer(gpa, snappy_v1, .{ .max_uncompressed_page_bytes = page_bytes - 1 });
    defer reader.deinit();
    try std.testing.expectError(error.PageTooLarge, reader.readColumn(gpa, 0, 2, .{}));
    reader.options.max_uncompressed_page_bytes = page_bytes;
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
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: Table = try .of(arena.allocator(), .{
        &[_]?i64{ 1, null, 2, 1, 2, null, 1, 2, 1 },
        &[_]?[]const u8{ comptime support.repeat("a", 100), null, comptime support.repeat("b", 200), comptime support.repeat("a", 100), comptime support.repeat("c", 1024), null, comptime support.repeat("d", 2048), comptime support.repeat("c", 1024), "z" },
    });
    try support.expectColumns(&reader, table.columns);
    const present = [_][]const i64{ &.{ 1, 2, 1 }, &.{ 2, 1, 2 }, &.{1} };
    try std.testing.expectEqual(present.len, reader.metadata.row_groups.len);
    for (present, 0..) |values, group| {
        var batch = try reader.readColumn(gpa, group, 0, .{ .layout = .dense });
        defer batch.deinit(gpa);
        try support.expectValues(i64, values, try batch.values(i64));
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
        const signaling_nans = [_]u32{ 0x7f800001, 0xff800001 };
        const negative_zero = 0x80000000;
        for (values, signaling_nans ++ .{negative_zero}) |value, expected| {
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
    try std.testing.expectEqual(@as(i32, @bitCast(@as(u32, 0xff00_0003))), (try batch.values(i32))[2]);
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
    const unknown_id = 2 * 4;
    const first_page_type = 5;
    var page_type = flat_plain.*;
    try std.testing.expectEqual(@as(u8, 0), page_type[first_page_type]);
    page_type[first_page_type] = unknown_id;
    var bad_page = try zparq.openBuffer(gpa, &page_type, .{});
    defer bad_page.deinit();
    try std.testing.expectError(error.UnsupportedPage, bad_page.readColumn(gpa, 0, 0, .{}));

    const eight_plain_values = [_]u8{ 0x15, 2 * 8, 0x15, 0 };
    var encoding = flat_plain.*;
    const at = std.mem.indexOf(u8, &encoding, &eight_plain_values) orelse return error.TestUnexpectedResult;
    encoding[at + 3] = unknown_id;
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
    const chunks = try memory.dupe(zparq.metadata.ColumnMetaData, &.{.{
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

const header_bytes = 17;

fn pageHeader(uncompressed: u8, stored: u8, values: u8, encoding: zparq.Encoding) [header_bytes]u8 {
    const rle: u8 = @intCast(2 * support.enumToInt(zparq.Encoding.rle));
    return .{ 0x15, 0, 0x15, 2 * uncompressed, 0x15, 2 * stored, 0x2c, 0x15, 2 * values, 0x15, @intCast(2 * support.enumToInt(encoding)), 0x15, rle, 0x15, rle, 0, 0 };
}

const one_and_two = [_]u8{ 1, 0, 0, 0, 2, 0, 0, 0 };

test "[unit] - [compression]: decodes a Brotli page under a decode budget that has no room for the codec's own tables" {
    const stream = [_]u8{ 0x62, 0x00, 0x00, 0x00, 0x54, 0x98, 0x58, 0x01, 0x02, 0x49, 0x01, 0x50, 0x07 };
    const bytes = pageHeader("abab".len, stream.len, 1, .plain) ++ stream;
    var reader = try openChunk(gpa, &bytes, int32_column, 1, .brotli, .{ .max_decode_bytes = 2048 });
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 0, .{ .layout = .dense });
    defer batch.deinit(gpa);
    try std.testing.expectEqualSlices(u8, "abab", batch.value_bytes.items);
}

test "[unit] - [compression]: a Snappy page body keeps capacity for the page alone" {
    const stream = [_]u8{ 4, 0x0c, 'a', 'b', 'a', 'b' };
    const bytes = pageHeader("abab".len, stream.len, 1, .plain) ++ stream;
    var reader = try openChunk(gpa, &bytes, int32_column, 1, .snappy, .{});
    defer reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 0, .{ .layout = .dense });
    defer batch.deinit(gpa);
    try std.testing.expectEqualSlices(u8, "abab", batch.value_bytes.items);
    try std.testing.expectEqual("abab".len, reader.scratch.decompressed.capacity);
}

test "[failure] - [data page]: a PLAIN value section with bytes past its values is corrupt" {
    const body = one_and_two ++ [_]u8{9};
    const bytes = pageHeader(body.len, body.len, 2, .plain) ++ body;
    var reader = try openChunk(gpa, &bytes, int32_column, 2, .uncompressed, .{});
    defer reader.deinit();
    try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{ .layout = .dense }));
}

test "[unit] - [data page]: eight zero bytes after the values are the padding of fastparquet" {
    for (0..18) |extra| {
        for ([_]u8{ 0, 1 }) |last| {
            var body: [one_and_two.len + 18]u8 = one_and_two ++ @as([18]u8, @splat(0));
            const size: u8 = @intCast(one_and_two.len + extra);
            if (extra > 0) body[size - 1] = last;
            const bytes = pageHeader(size, size, 2, .plain) ++ body;
            var reader = try openChunk(gpa, bytes[0 .. header_bytes + @as(usize, size)], int32_column, 2, .uncompressed, .{});
            defer reader.deinit();
            if (extra == 0 or (extra == 8 and last == 0)) {
                var batch = try reader.readColumn(gpa, 0, 0, .{});
                defer batch.deinit(gpa);
                try support.expectValues(i32, &.{ 1, 2 }, try batch.values(i32));
            } else try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{}));
        }
    }
}

fn appendLength(list: *std.ArrayList(u8), length: usize) !void {
    var left = length;
    while (left >= 0x80) : (left >>= 7) try list.append(gpa, @as(u8, @truncate(left)) | 0x80);
    try list.append(gpa, @intCast(left));
}

const snappy_block = 64 * 1024;

fn literalPage(body: []const u8, values: usize) ![]u8 {
    var stored: std.ArrayList(u8) = .empty;
    defer stored.deinit(gpa);
    try appendLength(&stored, body.len);
    var at: usize = 0;
    while (at < body.len) : (at += snappy_block) {
        const literal = body[at..@min(at + snappy_block, body.len)];
        const literal_with_a_length_of_two_bytes = 61 << 2;
        try stored.append(gpa, literal_with_a_length_of_two_bytes);
        try stored.appendSlice(gpa, std.mem.asBytes(&@as(u16, @intCast(literal.len - 1))));
        try stored.appendSlice(gpa, literal);
    }
    var bytes: std.ArrayList(u8) = .empty;
    errdefer bytes.deinit(gpa);
    const small = pageHeader(0, 0, 0, .plain);
    try bytes.appendSlice(gpa, small[0..3]);
    try appendLength(&bytes, 2 * body.len);
    try bytes.appendSlice(gpa, small[4..5]);
    try appendLength(&bytes, 2 * stored.items.len);
    try bytes.appendSlice(gpa, small[6..8]);
    try appendLength(&bytes, 2 * values);
    try bytes.appendSlice(gpa, small[9..]);
    try bytes.appendSlice(gpa, stored.items);
    return bytes.toOwnedSlice(gpa);
}

test "[edge] - [data page]: the bytes after the values of a large Snappy page may start in one block and end in the next" {
    const zeros: [9]u8 = @splat(0);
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
    const three_values = [_]u8{ 1, 2, 3 } ++ @as([9]u8, @splat(0));
    {
        const bytes = pageHeader(three_values.len, three_values.len, 3, .byte_stream_split) ++ three_values;
        var reader = try openChunk(gpa, &bytes, int32_column, 3, .uncompressed, .{});
        defer reader.deinit();
        var batch = try reader.readColumn(gpa, 0, 0, .{});
        defer batch.deinit(gpa);
        try support.expectValues(i32, &.{ 1, 2, 3 }, try batch.values(i32));
    }
    for ([_]u8{ 2, 4 }) |count| {
        const bytes = pageHeader(three_values.len, three_values.len, count, .byte_stream_split) ++ three_values;
        var reader = try openChunk(gpa, &bytes, int32_column, count, .uncompressed, .{});
        defer reader.deinit();
        try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{}));
    }
}

test "[unit] - [columns]: a page header with a long bound is read, and refused past the header limit" {
    var chunk: std.ArrayList(u8) = .empty;
    defer chunk.deinit(gpa);
    const header = pageHeader(@sizeOf(i32), @sizeOf(i32), 1, .plain);
    const ends = 2;
    const statistics_with_a_maximum = [_]u8{ 0x1c, 0x18 };
    const maximum_bytes = 70_000;
    try chunk.appendSlice(gpa, header[0 .. header_bytes - ends] ++ statistics_with_a_maximum);
    try appendLength(&chunk, maximum_bytes);
    try chunk.appendNTimes(gpa, 'x', maximum_bytes);
    try chunk.appendNTimes(gpa, 0, 1 + ends);
    try chunk.appendSlice(gpa, one_and_two[0..4]);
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
    const bytes = pageHeader(one_and_two.len, one_and_two.len, 2, .plain) ++ one_and_two;
    var reader = try openChunk(gpa, &bytes, int32_column, 2, .uncompressed, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].columns[0].total_compressed_size = 0;
    try std.testing.expectError(error.Truncated, reader.readColumn(gpa, 0, 0, .{}));
}

test "[failure] - [columns]: a level above the highest of its column is corrupt" {
    var column = int32_column;
    column.max_definition_level = 2;
    for ([_]u8{ 2, 3 }) |level| {
        const two_levels_in_a_run = 2 * 2;
        const body = [_]u8{ 2, 0, 0, 0, two_levels_in_a_run, level } ++ one_and_two;
        var reader = try openChunk(gpa, &(pageHeader(body.len, body.len, 2, .plain) ++ body), column, 2, .uncompressed, .{});
        defer reader.deinit();
        if (level > column.max_definition_level) {
            try std.testing.expectError(error.CorruptPage, reader.readColumn(gpa, 0, 0, .{}));
            continue;
        }
        var batch = try reader.readColumn(gpa, 0, 0, .{});
        defer batch.deinit(gpa);
        try support.expectValues(i32, &.{ 1, 2 }, try batch.values(i32));
    }
}

const repeated_column: zparq.metadata.Column = .{ .node = 0, .path = &.{"x"}, .physical_type = .int32, .type_length = 0, .max_definition_level = 1, .max_repetition_level = 1, .element_definition_level = 1, .list_definition_levels = &.{1} };

test "[unit] - [columns]: levels in the old BIT_PACKED encoding start at the highest bit" {
    const repetition = 0b0101_0000;
    const definition = 0b1111_0000;
    const body = [_]u8{ repetition, definition } ++ one_and_two ++ one_and_two;
    var header = pageHeader(body.len, body.len, 5, .plain);
    for ([_]usize{ 12, 14 }) |level_encoding| header[level_encoding] = 2 * 4;
    var reader = try openChunk(gpa, &(header ++ body), repeated_column, 5, .uncompressed, .{});
    defer reader.deinit();
    reader.metadata.row_groups[0].num_rows = 3;
    var batch = try reader.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try std.testing.expectEqualSlices(u16, &.{ 0, 1, 0, 1, 0 }, batch.rep_levels.items);
    try std.testing.expectEqualSlices(u16, &.{ 1, 1, 1, 1, 0 }, batch.def_levels.items);
    try support.expectValues(i32, &.{ 1, 2, 1, 2 }, try batch.values(i32));
    try std.testing.expectEqual(3, batch.rowCount());
}

test "[failure] - [columns]: a repeated chunk that starts inside a record is corrupt" {
    const run_of_two = 2 << 1;
    const levels_1_1 = [_]u8{ 2, 0, 0, 0, run_of_two, 1 };
    const levels_0_0 = [_]u8{ 2, 0, 0, 0, run_of_two, 0 };
    const starts_inside = pageHeader(20, 20, 2, .plain) ++ levels_1_1 ++ levels_1_1 ++ one_and_two;
    var bad = try openChunk(gpa, &starts_inside, repeated_column, 2, .uncompressed, .{});
    defer bad.deinit();
    try std.testing.expectError(error.CorruptPage, bad.readColumn(gpa, 0, 0, .{}));

    const starts_records = pageHeader(20, 20, 2, .plain) ++ levels_0_0 ++ levels_1_1 ++ one_and_two;
    var good = try openChunk(gpa, &starts_records, repeated_column, 2, .uncompressed, .{});
    defer good.deinit();
    var batch = try good.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try support.expectValues(i32, &.{ 1, 2 }, try batch.values(i32));
    try std.testing.expectEqualSlices(u16, &.{ 0, 0 }, batch.rep_levels.items);
    try std.testing.expectEqual(@as(usize, 2), batch.rowCount());
}

fn appendLevelsPage(chunk: *std.ArrayList(u8), repetition: []const u2, definition: []const u2) !void {
    const packed_group = 0x03;
    try chunk.appendSlice(gpa, &pageHeader(14, 14, @intCast(repetition.len), .plain));
    for ([_][]const u2{ repetition, definition }) |levels| {
        var group: [2]u8 = @splat(0);
        for (levels, 0..) |level, i| group[i / 4] |= @as(u8, level) << @intCast(2 * (i % 4));
        try chunk.appendSlice(gpa, &.{ 3, 0, 0, 0, packed_group, group[0], group[1] });
    }
}

test "[failure] - [columns]: an entry that adds to a list no element started is corrupt" {
    const column: zparq.metadata.Column = .{ .node = 0, .path = &.{ "a", "b", "x" }, .physical_type = .int32, .type_length = 0, .max_definition_level = 3, .max_repetition_level = 2, .element_definition_level = 2, .list_definition_levels = &.{ 1, 2 } };
    const Case = struct { repetition: []const u2, definition: []const u2, valid: bool };
    for ([_]Case{
        .{ .repetition = &.{ 0, 1, 1, 0, 0 }, .definition = &.{ 1, 1, 2, 0, 0 }, .valid = true },
        .{ .repetition = &.{ 0, 2, 1, 2 }, .definition = &.{ 2, 2, 2, 2 }, .valid = true },
        .{ .repetition = &.{ 0, 1 }, .definition = &.{ 0, 2 }, .valid = false },
        .{ .repetition = &.{ 0, 1 }, .definition = &.{ 2, 0 }, .valid = false },
        .{ .repetition = &.{ 0, 1, 2 }, .definition = &.{ 2, 1, 2 }, .valid = false },
        .{ .repetition = &.{ 0, 0, 2 }, .definition = &.{ 0, 2, 1 }, .valid = false },
    }) |case| {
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

const index_page = blk: {
    const page_type = [_]u8{ 0x15, 0x02 };
    const sizes = [_]u8{ 0x15, 2 * 4, 0x15, 2 * 4 };
    const empty_header = [_]u8{ 0x3c, 0x00, 0x00 };
    const body = [_]u8{ 0xde, 0xad, 0xbe, 0xef };
    break :blk page_type ++ sizes ++ empty_header ++ body;
};

const last_column = 6;

fn withIndexPage(comptime after_values: bool, twice: bool) !struct { file: []u8, size: i64 } {
    var original = try zparq.openBuffer(gpa, flat_plain, .{});
    defer original.deinit();
    const chunk = original.metadata.row_groups[0].columns[last_column];
    const start: usize = @intCast(chunk.data_page_offset);
    const end = start + @as(usize, @intCast(chunk.total_compressed_size));
    const at = if (after_values) end else start;
    const again = if (twice) flat_plain[start..end] else "";
    const file = try std.mem.concat(gpa, u8, &.{ flat_plain[0..at], &index_page, again, flat_plain[at..] });
    return .{ .file = file, .size = @intCast(end - start + index_page.len + again.len) };
}

test "[integration] - [columns]: an index page between data pages, after them, or before them is skipped" {
    var original = try zparq.openBuffer(gpa, flat_plain, .{});
    defer original.deinit();
    var expected = try original.readColumn(gpa, 0, last_column, .{});
    defer expected.deinit(gpa);
    const between = try withIndexPage(true, true);
    const after = try withIndexPage(true, false);
    const before = try withIndexPage(false, false);
    for ([_]@TypeOf(between){ between, after, before }, [_]usize{ 2, 1, 1 }) |spliced, copies| {
        defer gpa.free(spliced.file);
        var reader = try zparq.openBuffer(gpa, spliced.file, .{});
        defer reader.deinit();
        const chunk = &reader.metadata.row_groups[0].columns[last_column];
        reader.metadata.row_groups[0].num_rows = @intCast(copies * expected.len);
        chunk.num_values = @intCast(copies * expected.len);
        chunk.total_compressed_size = spliced.size;
        var batch = try reader.readColumn(gpa, 0, last_column, .{});
        defer batch.deinit(gpa);
        var cursor = try zparq.ColumnCursor.init(&reader, 0, last_column, .{ .max_rows = 3 });
        defer cursor.deinit();
        var row: usize = 0;
        while (try cursor.next()) |view| for (0..view.len) |i| {
            const source = row % expected.len;
            try std.testing.expectEqual(expected.isNull(source), batch.isNull(row));
            try std.testing.expectEqual(expected.isNull(source), view.isNull(i));
            if (!view.isNull(i)) {
                try std.testing.expectEqualStrings(expected.byteArray(source), batch.byteArray(row));
                try std.testing.expectEqualStrings(expected.byteArray(source), view.byteArray(i));
            }
            row += 1;
        };
        try std.testing.expectEqual(copies * expected.len, row);
        try std.testing.expectEqual(row, batch.rowCount());
    }
}

test "[integration] - [columns]: pages without values before others, between them, or after them are skipped" {
    const one = one_and_two[0..4].*;
    const two = one_and_two[4..8].*;
    const version_1 = pageHeader(0, 0, 0, .plain) ++ pageHeader(4, 4, 1, .plain) ++ one ++ pageHeader(0, 0, 0, .plain) ++ pageHeader(4, 4, 1, .plain) ++ two ++ pageHeader(0, 0, 0, .plain);
    const version_2 = plainPageHeaderV2(0, 0) ++ plainPageHeaderV2(4, 1) ++ one ++ plainPageHeaderV2(0, 0) ++ plainPageHeaderV2(4, 1) ++ two ++ plainPageHeaderV2(0, 0);
    for ([_][]const u8{ &version_1, &version_2 }) |chunk| {
        var reader = try openChunk(gpa, chunk, int32_column, 2, .uncompressed, .{});
        defer reader.deinit();
        var batch = try reader.readColumn(gpa, 0, 0, .{});
        defer batch.deinit(gpa);
        try support.expectValues(i32, &.{ 1, 2 }, try batch.values(i32));
        var cursor = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 1 });
        defer cursor.deinit();
        try support.expectValues(i32, &.{1}, try (try cursor.next()).?.values(i32));
        try support.expectValues(i32, &.{2}, try (try cursor.next()).?.values(i32));
        try std.testing.expectEqual(null, try cursor.next());
    }
}

fn plainPageHeaderV2(bytes: u8, values: u8) [21]u8 {
    return .{ 0x15, 6, 0x15, 2 * bytes, 0x15, 2 * bytes, 0x5c, 0x15, 2 * values, 0x15, 0, 0x15, 2 * values, 0x15, 0, 0x15, 0, 0x15, 0, 0, 0 };
}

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

fn pageBytes(file: []const u8) struct { first: usize, last: usize } {
    const footer_len = std.mem.readInt(u32, file[file.len - 8 ..][0..4], .little);
    return .{ .first = 4, .last = file.len - 8 - footer_len };
}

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

fn dictionaryChunkFile() ![]u8 {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const table: Table = try .of(arena.allocator(), .{&[_]i32{ 1, 2, 1, 2, 1, 2, 1, 2 }});
    return table.file(.{ .compression = .uncompressed, .dictionary = .all, .page_index = false }, Table.one_group);
}

test "[failure] - [dictionary page]: a second dictionary page in a chunk is corrupt" {
    const file = try dictionaryChunkFile();
    defer gpa.free(file);
    var original = try zparq.openBuffer(gpa, file, .{});
    defer original.deinit();
    const chunk = original.metadata.row_groups[0].columns[0];
    const dictionary: usize = @intCast(chunk.dictionary_page_offset.?);
    const data: usize = @intCast(chunk.data_page_offset);
    var expected = try original.readColumn(gpa, 0, 0, .{});
    defer expected.deinit(gpa);
    try support.expectValues(i32, &.{ 1, 2, 1, 2, 1, 2, 1, 2 }, try expected.values(i32));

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
    const file = try dictionaryChunkFile();
    defer gpa.free(file);
    var original = try zparq.openBuffer(gpa, file, .{});
    const data: usize = @intCast(original.metadata.row_groups[0].columns[0].data_page_offset);
    original.deinit();
    const last_byte_of_the_second_entry = data - 1;
    file[last_byte_of_the_second_entry] ^= 0x03;
    var reader = try zparq.openBuffer(gpa, file, .{});
    defer reader.deinit();
    try std.testing.expectError(error.PageChecksumMismatch, reader.readColumn(gpa, 0, 0, .{}));
    var unchecked = try zparq.openBuffer(gpa, file, .{ .verify_checksums = false });
    defer unchecked.deinit();
    var batch = try unchecked.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try support.expectValues(i32, &.{ 1, 0x03000002, 1, 0x03000002, 1, 0x03000002, 1, 0x03000002 }, try batch.values(i32));
}
