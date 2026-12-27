//! Reads a file with the public API and prints the path, the row count, and the null count of each
//! leaf column in the first row group.

const std = @import("std");
const zparq = @import("zparq");

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 2) return error.InvalidArgument;
    const file = try std.Io.Dir.cwd().openFile(init.io, args[1], .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(init.gpa);
    var buffer: [1024]u8 = undefined;
    var out = std.Io.File.stdout().writerStreaming(init.io, &buffer);
    for (reader.metadata.columns, 0..) |column, index| {
        try reader.readColumnInto(init.gpa, 0, index, .{}, &batch);
        for (column.path, 0..) |part, i| try out.interface.print("{s}{s}", .{ if (i == 0) "" else ".", part });
        try out.interface.print(" rows={d} nulls={d}\n", .{ batch.rowCount(), batch.nullCount() });
    }
    try out.interface.flush();
}
