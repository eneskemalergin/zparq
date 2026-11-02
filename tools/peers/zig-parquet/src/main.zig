//! zig-parquet reader for the Kikkon column-scan cases.
//!
//! Loads the file once, then decodes one column to Arrow arrays from those
//! bytes `repeats` times. Pure-Zig codecs (the library default algorithm path).

const std = @import("std");
const parquet = @import("parquet");

const Column = enum { int64, float64, string, bool };

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;
    const args = try init.minimal.args.toSlice(allocator);
    if (args.len < 4) {
        std.debug.print("usage: parquet_scan <file> <column> <repeats>\n", .{});
        return error.InvalidArgument;
    }

    const path = args[1];
    const column = std.meta.stringToEnum(Column, args[2]) orelse {
        std.debug.print("unsupported column {s}\n", .{args[2]});
        return error.InvalidArgument;
    };
    const repeats = try std.fmt.parseInt(usize, args[3], 10);
    const bytes = try readFile(io, allocator, path);
    defer allocator.free(bytes);

    var rows: i64 = 0;
    var nulls: i64 = 0;
    var acc: u64 = 0;
    for (0..repeats) |_| {
        const reduced = try scan(allocator, bytes, column);
        rows = reduced.rows;
        nulls = reduced.nulls;
        acc = reduced.acc;
    }

    var stdout_buf: [128]u8 = undefined;
    var stdout_stream = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_stream.interface;
    try stdout.print("rows={d} nulls={d} acc={d}\n", .{ rows, nulls, acc });
    try stdout.flush();
}

const Reduced = struct { rows: i64, nulls: i64, acc: u64 };

fn scan(allocator: std.mem.Allocator, bytes: []const u8, column: Column) !Reduced {
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();

    const index: usize = switch (column) {
        .int64 => 0,
        .float64 => 1,
        .string => 2,
        .bool => 3,
    };
    var indices = [_]usize{index};

    var rows: i64 = 0;
    var nulls: i64 = 0;
    var acc: u64 = 0;
    const groups = reader.getNumRowGroups();
    var float_sum: f64 = 0;
    for (0..groups) |group| {
        var result = try parquet.readRowGroupAsArrow(
            allocator,
            reader.getSource(),
            reader.metadata,
            group,
            &indices,
        );
        defer result.deinit();
        const array = &result.arrays[0];
        rows += array.length;
        nulls += array.null_count;
        if (column == .float64) float_sum = sumFloat64(array, float_sum) else acc +%= try reduce(array, column);
    }
    if (column == .float64) acc = @bitCast(float_sum);
    return .{ .rows = rows, .nulls = nulls, .acc = acc };
}

fn reduce(array: *const parquet.ArrowArray, column: Column) !u64 {
    if (array.dictionary != null) return error.DictionaryLeftEncoded;
    return switch (column) {
        .int64 => sumInt64(array),
        .float64 => @bitCast(sumFloat64(array, 0)),
        .string => sumStringBytes(array),
        .bool => countTrue(array),
    };
}

fn isValid(array: *const parquet.ArrowArray, index: usize) bool {
    if (array.null_count == 0) return true;
    const bitmap: [*]const u8 = @ptrCast(array.buffers[0] orelse return false);
    const bit: usize = @as(usize, @intCast(array.offset)) + index;
    return (bitmap[bit >> 3] >> @as(u3, @intCast(bit & 7))) & 1 == 1;
}

fn sumInt64(array: *const parquet.ArrowArray) u64 {
    const data: [*]const i64 = @ptrCast(@alignCast(array.buffers[1].?));
    const base: usize = @intCast(array.offset);
    var sum: i64 = 0;
    for (0..@as(usize, @intCast(array.length))) |i| {
        if (isValid(array, i)) sum +%= data[base + i];
    }
    return @bitCast(sum);
}

fn sumFloat64(array: *const parquet.ArrowArray, initial: f64) f64 {
    const data: [*]const f64 = @ptrCast(@alignCast(array.buffers[1].?));
    const base: usize = @intCast(array.offset);
    var sum: f64 = initial;
    for (0..@as(usize, @intCast(array.length))) |i| {
        if (isValid(array, i)) sum += data[base + i];
    }
    return sum;
}

fn sumStringBytes(array: *const parquet.ArrowArray) u64 {
    const offsets: [*]const i32 = @ptrCast(@alignCast(array.buffers[1].?));
    const base: usize = @intCast(array.offset);
    var total: u64 = 0;
    for (0..@as(usize, @intCast(array.length))) |i| {
        if (!isValid(array, i)) continue;
        const start = offsets[base + i];
        const end = offsets[base + i + 1];
        total += @intCast(end - start);
    }
    return total;
}

fn countTrue(array: *const parquet.ArrowArray) u64 {
    const bits: [*]const u8 = @ptrCast(array.buffers[1].?);
    const base: usize = @intCast(array.offset);
    var count: u64 = 0;
    for (0..@as(usize, @intCast(array.length))) |i| {
        if (!isValid(array, i)) continue;
        const bit = base + i;
        if ((bits[bit >> 3] >> @as(u3, @intCast(bit & 7))) & 1 == 1) count += 1;
    }
    return count;
}

fn readFile(io: std.Io, allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    return std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .unlimited);
}
