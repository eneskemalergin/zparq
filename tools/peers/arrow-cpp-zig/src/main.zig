//! Zig 0.16 driver for Apache libparquet 25.0.1.
//!
//! The file is loaded once. Each repeat calls zp_scan_memory, which is
//! parquet::TypedColumnReader in libarrow_cpp_zig_scan.so. The decode is libparquet.
//! This binary exists so a Zig process can be compared with bench/zig, which
//! decodes the same files inside zig-parquet.

const std = @import("std");

extern fn zp_scan_memory(
    data: [*]const u8,
    len: usize,
    column: [*:0]const u8,
    rows: *i64,
    nulls: *i64,
    acc: *u64,
) c_int;

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;
    const args = try init.minimal.args.toSlice(allocator);
    if (args.len < 4) {
        std.debug.print("usage: parquet_scan <file> <column> <repeats>\n", .{});
        return error.InvalidArgument;
    }

    const path = args[1];
    const column = try allocator.dupeZ(u8, args[2]);
    defer allocator.free(column);
    const repeats = try std.fmt.parseInt(usize, args[3], 10);
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .unlimited);
    defer allocator.free(bytes);

    var rows: i64 = 0;
    var nulls: i64 = 0;
    var acc: u64 = 0;
    for (0..repeats) |_| {
        const rc = zp_scan_memory(bytes.ptr, bytes.len, column.ptr, &rows, &nulls, &acc);
        if (rc != 0) return error.ScanFailed;
    }

    var stdout_buf: [128]u8 = undefined;
    var stdout_stream = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_stream.interface;
    try stdout.print("rows={d} nulls={d} acc={d}\n", .{ rows, nulls, acc });
    try stdout.flush();
}
