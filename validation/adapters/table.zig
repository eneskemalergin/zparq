//! Writes a table that is in memory, for the time and the memory of a write alone.
//!
//!   zparq-table SOURCE [OUT] [--codec NAME] [--level N] [--auto-encodings]
//!
//! The whole source is read first. Without OUT the program ends there, so that its time can be
//! taken away from that of a write. With OUT it writes the table as one file with row groups of
//! up to 2^20 rows, and prints the bytes of the file and by how many KiB the write raised the
//! peak memory of the process above the table.

const std = @import("std");
const zparq = @import("zparq");

const group_rows = 1 << 20;

extern fn malloc_trim(pad: usize) c_int;

/// `args[0]` is the command name; the operands follow it.
pub fn run(init: std.process.Init, args: []const []const u8) !void {
    const gpa = init.gpa;
    var paths: [2][]const u8 = undefined;
    var count: usize = 0;
    var options: zparq.writer.RecordWriterOptions = .{ .max_group_rows = group_rows, .max_group_bytes = std.math.maxInt(usize) };
    var index: usize = 1;
    while (index < args.len) : (index += 1) {
        const more = index + 1 < args.len;
        if (std.mem.eql(u8, args[index], "--codec") and more) {
            index += 1;
            options.writer.compression = std.meta.stringToEnum(zparq.Codec, args[index]) orelse return error.InvalidArgument;
        } else if (std.mem.eql(u8, args[index], "--level") and more) {
            index += 1;
            options.writer.compression_level = try std.fmt.parseInt(i32, args[index], 10);
        } else if (std.mem.eql(u8, args[index], "--auto-encodings")) {
            options.writer.encodings = .auto;
        } else {
            if (count == paths.len) return error.InvalidArgument;
            paths[count] = args[index];
            count += 1;
        }
    }
    if (count == 0) return error.InvalidArgument;

    const source = try std.Io.Dir.cwd().openFile(init.io, paths[0], .{});
    defer source.close(init.io);
    var reader = try zparq.openFile(gpa, init.io, source, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{});
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    var arrays: std.ArrayList(zparq.arrow.Array) = .empty;
    defer {
        for (arrays.items) |*array| array.release.?(array);
        arrays.deinit(gpa);
    }
    while (try stream.nextArray()) |array| try arrays.append(gpa, array);
    if (count == 1) return;

    const before = try resetPeak(init.io);
    const file = try std.Io.Dir.cwd().createFile(init.io, paths[1], .{});
    defer file.close(init.io);
    var buffer: [64 * 1024]u8 = undefined;
    var sink = file.writerStreaming(init.io, &buffer);
    var writer = try zparq.writer.RecordWriter.init(gpa, &sink.interface, &schema, options);
    defer writer.deinit();
    for (arrays.items) |*array| try writer.writeArray(array);
    try writer.finish();

    const peak = try memory(init.io, "VmHWM:");
    var text: [96]u8 = undefined;
    var out = std.Io.File.stdout().writerStreaming(init.io, &text);
    try out.interface.print("bytes={d} added_kib={d}\n", .{ try file.length(init.io), peak -| before });
    try out.interface.flush();
}

/// Gives unused memory back and starts the peak of the process anew. Returns what it holds now.
fn resetPeak(io: std.Io) !usize {
    _ = malloc_trim(0);
    const references = try std.Io.Dir.cwd().openFile(io, "/proc/self/clear_refs", .{ .mode = .write_only });
    defer references.close(io);
    try references.writeStreamingAll(io, "5");
    return memory(io, "VmRSS:");
}

/// One figure of /proc/self/status, in KiB.
fn memory(io: std.Io, name: []const u8) !usize {
    var buffer: [8192]u8 = undefined;
    const file = try std.Io.Dir.cwd().openFile(io, "/proc/self/status", .{});
    defer file.close(io);
    const text = buffer[0..try file.readStreaming(io, &.{&buffer})];
    const start = std.mem.indexOf(u8, text, name) orelse return error.NotFound;
    var words = std.mem.tokenizeAny(u8, text[start + name.len ..], " \t\n");
    return std.fmt.parseInt(usize, words.next() orelse return error.NotFound, 10);
}
