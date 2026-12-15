//! Streams the columns of a Parquet file as Arrow batches of 65,536 rows through zig-parquet's
//! ArrowBatchReader, on one thread, and reads every byte of every buffer. With --digest it prints
//! the digests that the other stream programs print (tools/peers/py/stream_common.py).
//!
//!   zig-parquet-stream [--digest] [--columns A,B] FILE
//!
//! Flat columns only.

const std = @import("std");
const parquet = @import("parquet");
const Sha256 = std.crypto.hash.sha2.Sha256;

pub fn main(init: std.process.Init) !void {
    const arena = init.arena.allocator();
    const args = try init.minimal.args.toSlice(arena);
    var digest = false;
    var names: []const u8 = "";
    var path: ?[]const u8 = null;
    var index: usize = 1;
    while (index < args.len) : (index += 1) {
        if (std.mem.eql(u8, args[index], "--digest")) {
            digest = true;
        } else if (std.mem.eql(u8, args[index], "--columns") and index + 1 < args.len) {
            index += 1;
            names = args[index];
        } else path = args[index];
    }
    const file = try std.Io.Dir.cwd().openFile(init.io, path orelse return error.InvalidArgument, .{});
    defer file.close(init.io);
    var reader = try parquet.openFileDynamic(init.gpa, file, init.io, .{});
    defer reader.deinit();

    var columns: std.ArrayList(usize) = .empty;
    var wanted = std.mem.tokenizeScalar(u8, names, ',');
    while (wanted.next()) |name| try columns.append(arena, try columnIndex(reader.getSchema(), name));
    std.mem.sort(usize, columns.items, {}, std.sort.asc(usize)); // in file order, as in the other programs
    var batches = try reader.columnBatches(.{ .columns = if (names.len > 0) columns.items else null });
    defer batches.deinit();
    var schema = try batches.schema();
    defer schema.doRelease();
    const count: usize = @intCast(schema.n_children);
    const fields = try arena.alloc(Field, if (digest) count else 0);
    for (fields) |*field| field.* = .{};

    var rows: u64 = 0;
    var parts: u64 = 0;
    var sum: u64 = 0;
    while (try batches.next()) |batch| {
        var held = batch;
        defer held.deinit();
        rows += @intCast(held.arrays[0].length);
        parts += 1;
        for (held.arrays, 0..) |*array, i| {
            const format = std.mem.span(schema.children.?[i].format);
            if (digest) try add(&fields[i], format, array) else sum ^= try touch(format, array);
        }
    }

    var buffer: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(init.io, &buffer);
    const out = &stdout.interface;
    try out.print("pass rows={d} batches={d}\n", .{ rows, parts });
    if (!digest) try out.print("sum={x}\n", .{sum});
    for (fields, 0..) |*field, i| {
        try out.print("FIELD {d} {s} {d} {d} {x} {x} {x}\n", .{
            i, std.mem.span(schema.children.?[i].name.?), rows, field.nulls, &field.validity.finalResult(), &field.lengths.finalResult(), &field.values.finalResult(),
        });
    }
    try out.flush();
}

/// The top-level columns of a flat file are the schema elements after the root.
fn columnIndex(schema: anytype, name: []const u8) !usize {
    for (schema[1..], 0..) |element, index| {
        if (std.mem.eql(u8, element.name, name)) return index;
    }
    return error.ColumnNotFound;
}

const Field = struct {
    nulls: u64 = 0,
    validity: Sha256 = .init(.{}),
    lengths: Sha256 = .init(.{}),
    values: Sha256 = .init(.{}),
};

/// The bytes of a value of a fixed-width format, or null for text and booleans.
fn width(format: []const u8) !?usize {
    if (format.len == 1) return switch (format[0]) {
        'b', 'u', 'z' => null,
        'c', 'C' => 1,
        's', 'S', 'e' => 2,
        'i', 'I', 'f' => 4,
        'l', 'L', 'g' => 8,
        else => error.UnsupportedFormat,
    };
    if (std.mem.startsWith(u8, format, "w:")) return try std.fmt.parseInt(usize, format[2..], 10);
    if (std.mem.startsWith(u8, format, "d:")) return 16;
    if (std.mem.eql(u8, format, "tdD") or std.mem.eql(u8, format, "ttm")) return 4;
    if (std.mem.startsWith(u8, format, "tt") or std.mem.startsWith(u8, format, "ts")) return 8;
    return error.UnsupportedFormat;
}

fn bit(bits: [*]const u8, index: usize) u8 {
    return (bits[index >> 3] >> @intCast(index & 7)) & 1;
}

/// Adds the rows of one batch to the digests of a field: one byte per row for its validity, and
/// for each present value its length, if it is text, and its bytes.
fn add(field: *Field, format: []const u8, array: *const parquet.ArrowArray) !void {
    const first: usize = @intCast(array.offset);
    const valid: ?[*]const u8 = if (array.buffers[0]) |bits| @ptrCast(bits) else null;
    const size = try width(format);
    const data: [*]const u8 = @ptrCast(array.buffers[1].?);
    for (first..first + @as(usize, @intCast(array.length))) |row| {
        const present = if (valid) |bits| bit(bits, row) else 1;
        field.validity.update(&.{present});
        if (present == 0) {
            field.nulls += 1;
        } else if (size) |n| {
            field.values.update(data[row * n ..][0..n]);
        } else if (format[0] == 'b') {
            field.values.update(&.{bit(data, row)});
        } else {
            const ends: [*]const i32 = @ptrCast(@alignCast(data));
            const start: usize = @intCast(ends[row]);
            const end: usize = @intCast(ends[row + 1]);
            field.lengths.update(&std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(end - start))));
            if (end > start) field.values.update(@as([*]const u8, @ptrCast(array.buffers[2].?))[start..end]);
        }
    }
}

/// Reads every byte of the buffers of one array, as a consumer does.
fn touch(format: []const u8, array: *const parquet.ArrowArray) !u64 {
    const rows: usize = @intCast(array.offset + array.length);
    var sum: u64 = if (array.buffers[0]) |bits| xor(@ptrCast(bits), (rows + 7) / 8) else 0;
    const data: [*]const u8 = @ptrCast(array.buffers[1].?);
    if (try width(format)) |n| {
        sum ^= xor(data, rows * n);
    } else if (format[0] == 'b') {
        sum ^= xor(data, (rows + 7) / 8);
    } else {
        const ends: [*]const i32 = @ptrCast(@alignCast(data));
        sum ^= xor(data, (rows + 1) * 4);
        if (array.buffers[2]) |bytes| sum ^= xor(@ptrCast(bytes), @intCast(ends[rows]));
    }
    return sum;
}

fn xor(bytes: [*]const u8, count: usize) u64 {
    const Block = @Vector(8, u64);
    var blocks: Block = @splat(0);
    var at: usize = 0;
    while (at + 64 <= count) : (at += 64) blocks ^= @as(Block, @bitCast(bytes[at..][0..64].*));
    var sum = @reduce(.Xor, blocks);
    while (at < count) : (at += 1) sum ^= bytes[at];
    return sum;
}
