//! zig-parquet reader for the Kikkon column-scan cases.
//!
//! Loads the file once, then decodes one column to Arrow arrays from those
//! bytes `repeats` times. Pure-Zig codecs (the library default algorithm path).

const std = @import("std");
const parquet = @import("parquet");

const Kind = enum { int64, float64, string, bool };

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;
    const args = try init.minimal.args.toSlice(allocator);
    // --reduction bytes_sum_mod64 sums the bytes of a byte-array column instead of its lengths.
    var first: usize = 1;
    var bytes_sum = false;
    if (args.len >= 3 and std.mem.eql(u8, args[1], "--reduction") and std.mem.eql(u8, args[2], "bytes_sum_mod64")) {
        bytes_sum = true;
        first = 3;
    }
    if (args.len - first < 3) {
        std.debug.print("usage: parquet_scan [--reduction bytes_sum_mod64] <file> <column> <repeats>\n", .{});
        return error.InvalidArgument;
    }

    const path = args[first];
    const column = args[first + 1];
    const repeats = try std.fmt.parseInt(usize, args[first + 2], 10);
    const bytes = try readFile(io, allocator, path);
    defer allocator.free(bytes);

    var rows: i64 = 0;
    var nulls: i64 = 0;
    var acc: u64 = 0;
    for (0..repeats) |_| {
        const reduced = try scan(allocator, bytes, column, bytes_sum);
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

fn scan(allocator: std.mem.Allocator, bytes: []const u8, name: []const u8, bytes_sum: bool) !Reduced {
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();

    const index = try columnIndex(reader.getSchema(), name);
    var indices = [_]usize{index};

    var rows: i64 = 0;
    var nulls: i64 = 0;
    var acc: u64 = 0;
    const groups = reader.getNumRowGroups();
    var kind: Kind = .int64;
    for (0..groups) |group| {
        var result = try parquet.readRowGroupAsArrow(
            allocator,
            reader.getSource(),
            reader.metadata,
            group,
            &indices,
        );
        defer result.deinit();
        kind = try kindOf(result.schema.children.?[index]);
        const array = &result.arrays[0];
        rows += array.length;
        nulls += array.null_count;
        acc +%= try reduce(array, kind, bytes_sum);
    }
    return .{ .rows = rows, .nulls = nulls, .acc = acc };
}

// The top-level columns of a flat file are the schema elements after the root.
fn columnIndex(schema: anytype, name: []const u8) !usize {
    for (schema[1..], 0..) |element, index| {
        if (element.num_children != null) return error.NestedColumnUnsupported;
        if (std.mem.eql(u8, element.name, name)) return index;
    }
    return error.ColumnNotFound;
}

// The reduction follows the Arrow type the reader produced, not the requested name.
fn kindOf(schema: *const parquet.ArrowSchema) !Kind {
    const format = std.mem.span(schema.format);
    if (std.mem.eql(u8, format, "l")) return .int64;
    if (std.mem.eql(u8, format, "g")) return .float64;
    if (std.mem.eql(u8, format, "u") or std.mem.eql(u8, format, "z")) return .string;
    if (std.mem.eql(u8, format, "b")) return .bool;
    return error.UnsupportedColumnType;
}

fn reduce(array: *const parquet.ArrowArray, kind: Kind, bytes_sum: bool) !u64 {
    if (array.dictionary != null) return error.DictionaryLeftEncoded;
    return switch (kind) {
        .int64 => sumInt64(array),
        .float64 => sumFloat64Bits(array),
        .string => sumStringBytes(array, bytes_sum),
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

// The IEEE-754 bit patterns of the valid values, summed as unsigned 64-bit integers.
fn sumFloat64Bits(array: *const parquet.ArrowArray) u64 {
    const data: [*]const f64 = @ptrCast(@alignCast(array.buffers[1].?));
    const base: usize = @intCast(array.offset);
    var sum: u64 = 0;
    for (0..@as(usize, @intCast(array.length))) |i| {
        if (isValid(array, i)) sum +%= @bitCast(data[base + i]);
    }
    return sum;
}

// The byte length of each valid value, or with bytes_sum the sum of its bytes.
fn sumStringBytes(array: *const parquet.ArrowArray, bytes_sum: bool) u64 {
    const offsets: [*]const i32 = @ptrCast(@alignCast(array.buffers[1].?));
    const data: ?[*]const u8 = if (array.buffers[2]) |ptr| @ptrCast(ptr) else null;
    const base: usize = @intCast(array.offset);
    var total: u64 = 0;
    for (0..@as(usize, @intCast(array.length))) |i| {
        if (!isValid(array, i)) continue;
        const start: usize = @intCast(offsets[base + i]);
        const end: usize = @intCast(offsets[base + i + 1]);
        if (!bytes_sum) {
            total += @intCast(end - start);
            continue;
        }
        if (end > start) for (data.?[start..end]) |byte| {
            total +%= byte;
        };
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
