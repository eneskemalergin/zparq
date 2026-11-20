//! zparq reader for the column-scan and record-batch cases.
//!
//! Scan modes:
//!   --layout dense|spaced
//!   --source buffer|file
//!   --reader reopen|reuse|stream|arrow|records|fields
//!     (arrow, records, and fields require --source file; stream reads either
//!     source, a buffer holding the whole file read once before the scans)
//!   --bool-reduce per-value|packed (default packed)
//!   --reduction bytes_sum_mod64 (a byte-array column sums its bytes, not its lengths)
//!
//! A scalar column is read by its physical type, so any column name works.
//! A float column reduces to the sum of its IEEE-754 bit patterns as unsigned
//! 64-bit integers, modulo 2**64; the sum is exact and independent of order.
//!
//! Record and field modes reduce each field by its Arrow type: integers sum
//! their values, byte arrays their lengths, floats their bit patterns, and
//! booleans count the true values.
//!
//! The positional arguments remain `<file> <column> <repeats>`. All modes
//! print the same `rows=... nulls=... acc=...` line.

const std = @import("std");

const zparq = @import("zparq");

const Column = enum { int64, float64, string, bool, int16, uint16, int32 };
const Source = enum { buffer, file };
const ReaderMode = enum { reopen, reuse, stream, arrow, records, fields };
const BoolReduce = enum { @"per-value", @"packed" };

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());

    var layout: zparq.Layout = .dense;
    var source: Source = .buffer;
    var reader_mode: ReaderMode = .reopen;
    var bool_reduce: BoolReduce = .@"packed";
    var bytes_sum = false;
    var index: usize = 1;
    while (index < args.len and std.mem.startsWith(u8, args[index], "--")) {
        const flag = args[index];
        if (std.mem.eql(u8, flag, "--layout")) {
            index += 1;
            if (index == args.len) return usage();
            layout = std.meta.stringToEnum(zparq.Layout, args[index]) orelse return usage();
        } else if (std.mem.eql(u8, flag, "--source")) {
            index += 1;
            if (index == args.len) return usage();
            source = std.meta.stringToEnum(Source, args[index]) orelse return usage();
        } else if (std.mem.eql(u8, flag, "--reader")) {
            index += 1;
            if (index == args.len) return usage();
            reader_mode = std.meta.stringToEnum(ReaderMode, args[index]) orelse return usage();
        } else if (std.mem.eql(u8, flag, "--bool-reduce")) {
            index += 1;
            if (index == args.len) return usage();
            bool_reduce = std.meta.stringToEnum(BoolReduce, args[index]) orelse return usage();
        } else if (std.mem.eql(u8, flag, "--reduction")) {
            index += 1;
            if (index == args.len) return usage();
            if (!std.mem.eql(u8, args[index], "bytes_sum_mod64")) return usage();
            bytes_sum = true;
        } else {
            return usage();
        }
        index += 1;
    }
    if (args.len - index < 3) return usage();
    const path = args[index];
    const column_name = args[index + 1];
    const repeats = try std.fmt.parseInt(usize, args[index + 2], 10);

    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(allocator);
    var result: Reduced = .{};
    if (reader_mode == .records or reader_mode == .fields or reader_mode == .arrow or (reader_mode == .stream and source == .file)) {
        if (source != .file) return error.InvalidArgument;
        const file = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer file.close(io);
        var reader = try zparq.openFile(allocator, io, file, .{});
        defer reader.deinit();
        switch (reader_mode) {
            .records => result = try scanRecords(allocator, &reader, column_name, repeats),
            .fields => result = try scanFields(allocator, &reader, column_name, repeats),
            .arrow => {
                const selected = reader.findColumn(column_name) orelse return error.MissingColumn;
                result = try scanArrow(allocator, &reader, selected, try scalarKind(&reader, selected), bytes_sum, repeats);
            },
            .stream => result = try streamColumn(&reader, column_name, bytes_sum, repeats),
            .reopen, .reuse => unreachable,
        }
    } else switch (source) {
        .buffer => {
            const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .unlimited);
            defer allocator.free(bytes);
            if (reader_mode == .stream) {
                var reader = try zparq.openBuffer(allocator, bytes, .{});
                defer reader.deinit();
                result = try streamColumn(&reader, column_name, bytes_sum, repeats);
            } else if (reader_mode == .reuse) {
                var reader = try zparq.openBuffer(allocator, bytes, .{});
                defer reader.deinit();
                result = try runRepeated(allocator, &reader, column_name, layout, bool_reduce, bytes_sum, repeats, &batch);
            } else {
                for (0..repeats) |_| {
                    var reader = try zparq.openBuffer(allocator, bytes, .{});
                    defer reader.deinit();
                    result = try scanReader(allocator, &reader, column_name, layout, bool_reduce, bytes_sum, &batch);
                }
            }
        },
        .file => {
            const file = try std.Io.Dir.cwd().openFile(io, path, .{});
            defer file.close(io);
            if (reader_mode == .reuse) {
                var reader = try zparq.openFile(allocator, io, file, .{});
                defer reader.deinit();
                result = try runRepeated(allocator, &reader, column_name, layout, bool_reduce, bytes_sum, repeats, &batch);
            } else {
                for (0..repeats) |_| {
                    var reader = try zparq.openFile(allocator, io, file, .{});
                    defer reader.deinit();
                    result = try scanReader(allocator, &reader, column_name, layout, bool_reduce, bytes_sum, &batch);
                }
            }
        },
    }

    var buffer: [128]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    try stdout.interface.print("rows={d} nulls={d} acc={d}\n", .{ result.rows, result.nulls, result.acc });
    try stdout.interface.flush();
}

fn scanArrow(allocator: std.mem.Allocator, reader: *zparq.Reader, index: usize, column: Column, bytes_sum: bool, repeats: usize) !Reduced {
    var out: Reduced = .{};
    for (0..repeats) |_| {
        out = .{};
        for (0..reader.metadata.row_groups.len) |group| {
            const records = try zparq.RecordBatchReader.init(allocator, reader, .{ .fields = &.{index}, .row_groups = &.{group} });
            var stream = zparq.arrow.exportRecordStream(records) catch |err| {
                var failed = records;
                failed.deinit();
                return err;
            };
            defer stream.release.?(&stream);
            var schema: zparq.arrow.Schema = .{};
            if (stream.get_schema.?(&stream, &schema) != 0) return error.ArrowExportFailed;
            defer schema.release.?(&schema);
            while (true) {
                var array: zparq.arrow.Array = .{};
                if (stream.get_next.?(&stream, &array) != 0) return error.ArrowExportFailed;
                const release = array.release orelse break;
                defer release(&array);
                out.rows += @intCast(array.length);
                reduceArray(&out, array.children.?[0], column, bytes_sum);
            }
        }
    }
    return out;
}

/// The selected fields as leaf indices and their reductions, from the names of a comma-separated list.
const Fields = struct {
    indices: std.ArrayList(usize) = .empty,

    fn parse(allocator: std.mem.Allocator, reader: *const zparq.Reader, names: []const u8) !Fields {
        for (reader.metadata.columns) |leaf| if (leaf.path.len != 1) return error.UnsupportedNesting;
        var fields: Fields = .{};
        errdefer fields.deinit(allocator);
        var names_it = std.mem.splitScalar(u8, names, ',');
        while (names_it.next()) |name| {
            const index = reader.findColumn(name) orelse return error.MissingColumn;
            try fields.indices.append(allocator, index);
        }
        return fields;
    }

    fn deinit(fields: *Fields, allocator: std.mem.Allocator) void {
        fields.indices.deinit(allocator);
    }
};

/// The reduction of each exported child, from its Arrow format.
fn kindsOf(allocator: std.mem.Allocator, schema: *const zparq.arrow.Schema, count: usize) ![]Column {
    if (@as(usize, @intCast(schema.n_children)) != count) return error.InvalidMetadata;
    const kinds = try allocator.alloc(Column, count);
    errdefer allocator.free(kinds);
    for (kinds, 0..) |*kind, i| kind.* = try kindOfFormat(std.mem.span(schema.children.?[i].format.?));
    return kinds;
}

fn kindOfFormat(format: []const u8) !Column {
    if (std.mem.eql(u8, format, "l")) return .int64;
    if (std.mem.eql(u8, format, "s")) return .int16;
    if (std.mem.eql(u8, format, "S")) return .uint16;
    if (std.mem.eql(u8, format, "i")) return .int32;
    if (std.mem.eql(u8, format, "g")) return .float64;
    if (std.mem.eql(u8, format, "u") or std.mem.eql(u8, format, "z")) return .string;
    if (std.mem.eql(u8, format, "b")) return .bool;
    return error.UnsupportedColumnType;
}

fn scanRecords(allocator: std.mem.Allocator, reader: *zparq.Reader, names: []const u8, repeats: usize) !Reduced {
    var fields = try Fields.parse(allocator, reader, names);
    defer fields.deinit(allocator);
    var result: Reduced = .{};
    for (0..repeats) |_| {
        result = .{};
        for (0..reader.metadata.row_groups.len) |group| {
            var record = try zparq.readRowGroupFields(allocator, reader, group, fields.indices.items);
            defer record.deinit();
            result.rows += @intCast(record.array.length);
            const kinds = try kindsOf(allocator, &record.schema, fields.indices.items.len);
            defer allocator.free(kinds);
            for (kinds, 0..) |kind, i| reduceArray(&result, record.array.children.?[i], kind, false);
        }
    }
    return result;
}

/// The decode budget of the field stream. The default 64 MiB refuses a wide
/// file: every leaf holds its decoded page, so the budget grows with the leaves.
const fields_decode_bytes: usize = 1 << 30;

/// Streams the selected fields as one record stream per file, and reads every batch of it.
fn scanFields(allocator: std.mem.Allocator, reader: *zparq.Reader, names: []const u8, repeats: usize) !Reduced {
    var fields = try Fields.parse(allocator, reader, names);
    defer fields.deinit(allocator);
    var out: Reduced = .{};
    for (0..repeats) |_| {
        out = .{};
        const records = try zparq.RecordBatchReader.init(allocator, reader, .{
            .fields = fields.indices.items,
            .max_decode_bytes = fields_decode_bytes,
        });
        var stream = zparq.arrow.exportRecordStream(records) catch |err| {
            var failed = records;
            failed.deinit();
            return err;
        };
        defer stream.release.?(&stream);
        var schema: zparq.arrow.Schema = .{};
        if (stream.get_schema.?(&stream, &schema) != 0) return error.ArrowExportFailed;
        defer schema.release.?(&schema);
        const kinds = try kindsOf(allocator, &schema, fields.indices.items.len);
        defer allocator.free(kinds);
        while (true) {
            var array: zparq.arrow.Array = .{};
            if (stream.get_next.?(&stream, &array) != 0) return error.ArrowExportFailed;
            const release = array.release orelse break;
            defer release(&array);
            out.rows += @intCast(array.length);
            for (kinds, 0..) |kind, i| reduceArray(&out, array.children.?[i], kind, false);
        }
    }
    return out;
}

fn isValid(bitmap: ?[*]const u8, i: usize) bool {
    const bits = bitmap orelse return true;
    return (bits[i / 8] >> @intCast(i % 8)) & 1 == 1;
}

fn reduceArray(out: *Reduced, array: *const zparq.arrow.Array, column: Column, bytes_sum: bool) void {
    out.nulls += @intCast(array.null_count);
    const buffers = array.buffers.?;
    const validity: ?[*]const u8 = if (buffers[0]) |ptr| @ptrCast(ptr) else null;
    const length: usize = @intCast(array.length);
    switch (column) {
        .int64 => {
            const values: [*]align(1) const i64 = @ptrCast(buffers[1].?);
            for (0..length) |i| if (isValid(validity, i)) {
                out.acc +%= @bitCast(values[i]);
            };
        },
        .int32 => {
            const values: [*]align(1) const i32 = @ptrCast(buffers[1].?);
            for (0..length) |i| if (isValid(validity, i)) {
                out.acc +%= @bitCast(@as(i64, values[i]));
            };
        },
        .int16 => {
            const values: [*]align(1) const i16 = @ptrCast(buffers[1].?);
            for (0..length) |i| if (isValid(validity, i)) {
                out.acc +%= @bitCast(@as(i64, values[i]));
            };
        },
        .uint16 => {
            const values: [*]align(1) const u16 = @ptrCast(buffers[1].?);
            for (0..length) |i| if (isValid(validity, i)) {
                out.acc +%= values[i];
            };
        },
        .float64 => {
            const values: [*]align(1) const f64 = @ptrCast(buffers[1].?);
            for (0..length) |i| if (isValid(validity, i)) {
                out.acc +%= @bitCast(values[i]);
            };
        },
        .bool => {
            const values: [*]const u8 = @ptrCast(buffers[1].?);
            for (0..length) |i| if (isValid(validity, i)) {
                out.acc +%= (values[i / 8] >> @intCast(i % 8)) & 1;
            };
        },
        .string => {
            const offsets: [*]align(1) const i32 = @ptrCast(buffers[1].?);
            // A byte array of empty values may have no data buffer at all.
            const data: ?[*]const u8 = if (buffers[2]) |ptr| @ptrCast(ptr) else null;
            for (0..length) |i| {
                if (!isValid(validity, i)) continue;
                const start: usize = @intCast(offsets[i]);
                const end: usize = @intCast(offsets[i + 1]);
                if (bytes_sum) {
                    if (end > start) for (data.?[start..end]) |byte| {
                        out.acc +%= byte;
                    };
                } else {
                    out.acc +%= end - start;
                }
            }
        },
    }
}

/// Scans the scalar column `name` with one column cursor, page by page.
fn streamColumn(reader: *zparq.Reader, name: []const u8, bytes_sum: bool, repeats: usize) !Reduced {
    const selected = reader.findColumn(name) orelse return error.MissingColumn;
    return scanStream(reader, selected, try scalarKind(reader, selected), bytes_sum, repeats);
}

fn scanStream(reader: *zparq.Reader, index: usize, column: Column, bytes_sum: bool, repeats: usize) !Reduced {
    var out: Reduced = .{};
    if (reader.metadata.row_groups.len == 0) return out;
    var cursor = try zparq.ColumnCursor.init(reader, 0, index, .{});
    defer cursor.deinit();
    for (0..repeats) |_| {
        out = .{};
        for (0..reader.metadata.row_groups.len) |group| {
            try cursor.select(group, index);
            while (try cursor.next()) |view| {
                out.rows += view.len;
                out.nulls += view.nullCount();
                switch (column) {
                    .int64 => for (try view.values(i64)) |value| {
                        out.acc +%= @bitCast(value);
                    },
                    .float64 => for (try view.values(f64), 0..) |value, i| {
                        if (!view.isNull(i)) out.acc +%= @bitCast(value);
                    },
                    .string => {
                        const offsets = view.batch.byteArrayOffsets();
                        const start = offsets[view.offset];
                        const end = offsets[view.offset + view.len];
                        if (bytes_sum) {
                            for (view.batch.byteArrayData()[start..end]) |byte| out.acc +%= byte;
                        } else {
                            out.acc += end - start;
                        }
                    },
                    .bool => out.acc += view.countTrue(),
                    .int16, .uint16, .int32 => return error.UnsupportedColumnType,
                }
            }
        }
    }
    return out;
}

fn usage() error{InvalidArgument} {
    std.debug.print(
        "usage: parquet_scan [--layout dense|spaced] [--source buffer|file] " ++
            "[--reader reopen|reuse|stream|arrow|records|fields] [--bool-reduce per-value|packed] " ++
            "[--reduction bytes_sum_mod64] <file> <column> <repeats>\n",
        .{},
    );
    return error.InvalidArgument;
}

const Reduced = struct { rows: u64 = 0, nulls: u64 = 0, acc: u64 = 0 };

fn runRepeated(
    allocator: std.mem.Allocator,
    reader: *zparq.Reader,
    column_name: []const u8,
    layout: zparq.Layout,
    bool_reduce: BoolReduce,
    bytes_sum: bool,
    repeats: usize,
    batch: *zparq.ColumnChunk,
) !Reduced {
    const index = reader.findColumn(column_name) orelse return error.MissingColumn;
    const column = try scalarKind(reader, index);
    var result: Reduced = .{};
    for (0..repeats) |_| {
        result = try scanColumn(allocator, reader, index, column, layout, bool_reduce, bytes_sum, batch);
    }
    return result;
}

fn scanReader(
    allocator: std.mem.Allocator,
    reader: *zparq.Reader,
    column_name: []const u8,
    layout: zparq.Layout,
    bool_reduce: BoolReduce,
    bytes_sum: bool,
    batch: *zparq.ColumnChunk,
) !Reduced {
    const index = reader.findColumn(column_name) orelse return error.MissingColumn;
    const column = try scalarKind(reader, index);
    return scanColumn(allocator, reader, index, column, layout, bool_reduce, bytes_sum, batch);
}

/// The scalar reduction of a flat leaf, from its physical type.
fn scalarKind(reader: *const zparq.Reader, index: usize) !Column {
    const leaf = reader.metadata.columns[index];
    if (leaf.max_repetition_level != 0) return error.UnsupportedNesting;
    return switch (leaf.physical_type) {
        .int64 => .int64,
        .double => .float64,
        .byte_array => .string,
        .boolean => .bool,
        else => error.UnsupportedColumnType,
    };
}

fn scanColumn(
    allocator: std.mem.Allocator,
    reader: *zparq.Reader,
    index: usize,
    column: Column,
    layout: zparq.Layout,
    bool_reduce: BoolReduce,
    bytes_sum: bool,
    batch: *zparq.ColumnChunk,
) !Reduced {
    var out: Reduced = .{};
    for (0..reader.metadata.row_groups.len) |group| {
        try reader.readColumnInto(allocator, group, index, .{ .layout = layout }, batch);
        out.rows += batch.len;
        out.nulls += batch.null_entries;
        switch (column) {
            .int64 => {
                var sum: i64 = 0;
                for (try batch.values(i64)) |value| {
                    sum +%= value;
                }
                out.acc +%= @bitCast(sum);
            },
            .float64 => for (try batch.values(f64), 0..) |value, i| {
                if (!batch.isNull(i)) out.acc +%= @bitCast(value);
            },
            .string => {
                const data = batch.byteArrayData();
                if (bytes_sum) {
                    for (data) |byte| out.acc +%= byte;
                } else {
                    out.acc += data.len;
                }
            },
            .bool => switch (bool_reduce) {
                .@"per-value" => for (0..batch.valueCount()) |i| {
                    if (!batch.isNull(i) and batch.boolean(i)) out.acc += 1;
                },
                .@"packed" => out.acc += batch.countTrue(),
            },
            .int16, .uint16, .int32 => return error.UnsupportedColumnType,
        }
    }
    return out;
}
