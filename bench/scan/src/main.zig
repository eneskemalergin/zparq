//! zarrow reader for the Kikkon column-scan cases.
//!
//! Scan modes:
//!   --layout dense|spaced
//!   --source buffer|file
//!   --reader reopen|reuse|stream|arrow|records (stream, arrow, and records require --source file)
//!   --bool-reduce per-value|packed
//!
//! The positional arguments remain `<file> <column> <repeats>`. All modes
//! print the same `rows=... nulls=... acc=...` line.

const std = @import("std");

const zarrow = @import("zarrow");

const Column = enum { int64, float64, string, bool };
const Source = enum { buffer, file };
const ReaderMode = enum { reopen, reuse, stream, arrow, records };
const BoolReduce = enum { per_value, @"packed" };

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());

    var layout: zarrow.Layout = .dense;
    var source: Source = .buffer;
    var reader_mode: ReaderMode = .reopen;
    var bool_reduce: BoolReduce = .per_value;
    var index: usize = 1;
    while (index < args.len and std.mem.startsWith(u8, args[index], "--")) {
        const flag = args[index];
        if (std.mem.eql(u8, flag, "--layout")) {
            index += 1;
            if (index == args.len) return usage();
            layout = std.meta.stringToEnum(zarrow.Layout, args[index]) orelse return usage();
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
            bool_reduce = if (std.mem.eql(u8, args[index], "per-value")) .per_value else std.meta.stringToEnum(BoolReduce, args[index]) orelse return usage();
        } else {
            return usage();
        }
        index += 1;
    }
    if (args.len - index < 3) return usage();
    const path = args[index];
    const column_name = args[index + 1];
    const column = if (reader_mode == .records) Column.int64 else std.meta.stringToEnum(Column, column_name) orelse {
        std.debug.print("unsupported column {s}\n", .{column_name});
        return error.InvalidArgument;
    };
    const repeats = try std.fmt.parseInt(usize, args[index + 2], 10);

    var batch: zarrow.Batch = .{};
    defer batch.deinit(allocator);
    var result: Reduced = .{};
    if (reader_mode == .stream or reader_mode == .arrow or reader_mode == .records) {
        if (source != .file) return error.InvalidArgument;
        const file = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer file.close(io);
        var reader = try zarrow.openFile(allocator, io, file, .{});
        defer reader.deinit();
        if (reader_mode == .records) {
            result = try scanRecords(allocator, &reader, column_name, repeats);
        } else {
            const selected = reader.findColumn(column_name) orelse return error.MissingColumn;
            result = if (reader_mode == .arrow) try scanArrow(allocator, &reader, selected, column, repeats) else try scanStream(&reader, selected, column, repeats);
        }
    } else switch (source) {
        .buffer => {
            const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .unlimited);
            defer allocator.free(bytes);
            if (reader_mode == .reuse) {
                var reader = try zarrow.openBuffer(allocator, bytes, .{});
                defer reader.deinit();
                result = try runRepeated(allocator, &reader, column_name, column, layout, bool_reduce, repeats, &batch);
            } else {
                for (0..repeats) |_| {
                    var reader = try zarrow.openBuffer(allocator, bytes, .{});
                    defer reader.deinit();
                    result = try scanReader(allocator, &reader, column_name, column, layout, bool_reduce, &batch);
                }
            }
        },
        .file => {
            const file = try std.Io.Dir.cwd().openFile(io, path, .{});
            defer file.close(io);
            if (reader_mode == .reuse) {
                var reader = try zarrow.openFile(allocator, io, file, .{});
                defer reader.deinit();
                result = try runRepeated(allocator, &reader, column_name, column, layout, bool_reduce, repeats, &batch);
            } else {
                for (0..repeats) |_| {
                    var reader = try zarrow.openFile(allocator, io, file, .{});
                    defer reader.deinit();
                    result = try scanReader(allocator, &reader, column_name, column, layout, bool_reduce, &batch);
                }
            }
        },
    }

    var buffer: [128]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    try stdout.interface.print("rows={d} nulls={d} acc={d}\n", .{ result.rows, result.nulls, result.acc });
    try stdout.interface.flush();
}

fn scanArrow(allocator: std.mem.Allocator, reader: *zarrow.Reader, index: usize, column: Column, repeats: usize) !Reduced {
    try validateColumn(reader, index, column);
    var out: Reduced = .{};
    for (0..repeats) |_| {
        out = .{};
        var float_sum: f64 = 0;
        for (0..reader.metadata.row_groups.len) |group| {
            var stream = try zarrow.arrow.exportStream(allocator, reader, group, index, .{});
            defer stream.release.?(&stream);
            var schema: zarrow.arrow.Schema = .{};
            if (stream.get_schema.?(&stream, &schema) != 0) return error.ArrowExportFailed;
            defer schema.release.?(&schema);
            while (true) {
                var array: zarrow.arrow.Array = .{};
                if (stream.get_next.?(&stream, &array) != 0) return error.ArrowExportFailed;
                const release = array.release orelse break;
                defer release(&array);
                out.rows += @intCast(array.length);
                reduceArray(&out, &float_sum, &array, column);
            }
        }
        if (column == .float64) out.acc = @bitCast(float_sum);
    }
    return out;
}

fn scanRecords(allocator: std.mem.Allocator, reader: *zarrow.Reader, names: []const u8, repeats: usize) !Reduced {
    for (reader.metadata.columns) |leaf| if (leaf.path.len != 1) return error.UnsupportedNesting;
    var indices: std.ArrayList(usize) = .empty;
    defer indices.deinit(allocator);
    var kinds: std.ArrayList(Column) = .empty;
    defer kinds.deinit(allocator);
    var names_it = std.mem.splitScalar(u8, names, ',');
    var has_float = false;
    while (names_it.next()) |name| {
        const kind = std.meta.stringToEnum(Column, name) orelse return error.InvalidArgument;
        const index = reader.findColumn(name) orelse return error.MissingColumn;
        try validateColumn(reader, index, kind);
        try indices.append(allocator, index);
        try kinds.append(allocator, kind);
        has_float = has_float or kind == .float64;
    }
    var result: Reduced = .{};
    for (0..repeats) |_| {
        result = .{};
        var float_sum: f64 = 0;
        for (0..reader.metadata.row_groups.len) |group| {
            var record = try zarrow.readRowGroupColumns(allocator, reader, group, indices.items);
            defer record.deinit();
            result.rows += @intCast(record.array.length);
            for (kinds.items, 0..) |kind, i| reduceArray(&result, &float_sum, record.array.children.?[i], kind);
        }
        if (has_float) result.acc +%= @bitCast(float_sum);
    }
    return result;
}

fn reduceArray(out: *Reduced, float_sum: *f64, array: *const zarrow.arrow.Array, column: Column) void {
    out.nulls += @intCast(array.null_count);
    const buffers = array.buffers.?;
    const validity: ?[*]const u8 = if (buffers[0]) |ptr| @ptrCast(ptr) else null;
    for (0..@intCast(array.length)) |i| {
        if (validity) |bitmap| if ((bitmap[i / 8] >> @intCast(i % 8)) & 1 == 0) continue;
        switch (column) {
            .int64 => {
                const values: [*]align(1) const i64 = @ptrCast(buffers[1].?);
                out.acc +%= @bitCast(values[i]);
            },
            .float64 => {
                const values: [*]align(1) const f64 = @ptrCast(buffers[1].?);
                float_sum.* += values[i];
            },
            .bool => {
                const values: [*]const u8 = @ptrCast(buffers[1].?);
                out.acc +%= (values[i / 8] >> @intCast(i % 8)) & 1;
            },
            .string => {
                const offsets: [*]align(1) const i32 = @ptrCast(buffers[1].?);
                out.acc +%= @intCast(offsets[i + 1] - offsets[i]);
            },
        }
    }
}

fn scanStream(reader: *zarrow.Reader, index: usize, column: Column, repeats: usize) !Reduced {
    try validateColumn(reader, index, column);
    var out: Reduced = .{};
    if (reader.metadata.row_groups.len == 0) return out;
    var cursor = try zarrow.ColumnCursor.init(reader, 0, index, .{});
    defer cursor.deinit();
    for (0..repeats) |_| {
        out = .{};
        var float_sum: f64 = 0;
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
                        if (!view.isNull(i)) float_sum += value;
                    },
                    .string => {
                        const offsets = view.batch.byteArrayOffsets();
                        out.acc += offsets[view.offset + view.len] - offsets[view.offset];
                    },
                    .bool => out.acc += view.countTrue(),
                }
            }
        }
        if (column == .float64) out.acc = @bitCast(float_sum);
    }
    return out;
}

fn usage() error{InvalidArgument} {
    std.debug.print(
        "usage: parquet_scan [--layout dense|spaced] [--source buffer|file] " ++
            "[--reader reopen|reuse|stream|arrow|records] [--bool-reduce per-value|packed] <file> <column> <repeats>\n",
        .{},
    );
    return error.InvalidArgument;
}

const Reduced = struct { rows: u64 = 0, nulls: u64 = 0, acc: u64 = 0 };

fn runRepeated(
    allocator: std.mem.Allocator,
    reader: *zarrow.Reader,
    column_name: []const u8,
    column: Column,
    layout: zarrow.Layout,
    bool_reduce: BoolReduce,
    repeats: usize,
    batch: *zarrow.Batch,
) !Reduced {
    const index = reader.findColumn(column_name) orelse return error.MissingColumn;
    try validateColumn(reader, index, column);
    var result: Reduced = .{};
    for (0..repeats) |_| {
        result = try scanColumn(allocator, reader, index, column, layout, bool_reduce, batch);
    }
    return result;
}

fn scanReader(
    allocator: std.mem.Allocator,
    reader: *zarrow.Reader,
    column_name: []const u8,
    column: Column,
    layout: zarrow.Layout,
    bool_reduce: BoolReduce,
    batch: *zarrow.Batch,
) !Reduced {
    const index = reader.findColumn(column_name) orelse return error.MissingColumn;
    try validateColumn(reader, index, column);
    return scanColumn(allocator, reader, index, column, layout, bool_reduce, batch);
}

fn validateColumn(reader: *const zarrow.Reader, index: usize, column: Column) !void {
    const leaf = reader.metadata.columns[index];
    if (leaf.max_repetition_level != 0) return error.UnsupportedNesting;
    const physical: zarrow.PhysicalType = switch (column) {
        .int64 => .int64,
        .float64 => .double,
        .string => .byte_array,
        .bool => .boolean,
    };
    if (leaf.physical_type != physical) return error.TypeMismatch;
}

fn scanColumn(
    allocator: std.mem.Allocator,
    reader: *zarrow.Reader,
    index: usize,
    column: Column,
    layout: zarrow.Layout,
    bool_reduce: BoolReduce,
    batch: *zarrow.Batch,
) !Reduced {
    var out: Reduced = .{};
    var float_sum: f64 = 0;
    for (0..reader.metadata.row_groups.len) |group| {
        try reader.readColumnInto(allocator, group, index, .{ .layout = layout }, batch);
        out.rows += batch.len;
        out.nulls += batch.null_count;
        switch (column) {
            .int64 => {
                var sum: i64 = 0;
                for (try batch.values(i64)) |value| {
                    sum +%= value;
                }
                out.acc +%= @bitCast(sum);
            },
            .float64 => for (try batch.values(f64), 0..) |value, i| {
                if (!batch.isNull(i)) float_sum += value;
            },
            .string => out.acc += batch.byteArrayData().len,
            .bool => switch (bool_reduce) {
                .per_value => for (0..batch.valueCount()) |i| {
                    if (!batch.isNull(i) and batch.boolean(i)) out.acc += 1;
                },
                .@"packed" => out.acc += batch.countTrue(),
            },
        }
    }
    if (column == .float64) out.acc = @bitCast(float_sum);
    return out;
}
