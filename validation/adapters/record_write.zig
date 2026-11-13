//! Rewrites a file through the record writer: every field of the source is read
//! as the reader's Arrow stream, and the stream is written back as Parquet.
//! The destination must not exist. `--discard` writes to a counting sink and
//! prints the rows and bytes, for timing. `--bare` turns off statistics, the
//! page index, and the dictionary, the configuration of the Arrow C++ rewrite
//! it is compared with.

const std = @import("std");
const zparq = @import("zparq");

/// `args[0]` is the command name; the operands follow it.
pub fn run(init: std.process.Init, args: []const []const u8) !void {
    if (args.len < 3) return error.InvalidArgument;
    var options: zparq.writer.RecordWriterOptions = .{};
    var index: usize = 3;
    while (index < args.len) : (index += 1) {
        if (std.mem.eql(u8, args[index], "--bare")) {
            options.writer.statistics = false;
            options.writer.page_index = false;
            options.writer.dictionary = .off;
        } else if (std.mem.eql(u8, args[index], "--group-rows") and index + 1 < args.len) {
            index += 1;
            options.max_group_rows = try std.fmt.parseInt(usize, args[index], 10);
        } else if (std.mem.eql(u8, args[index], "--group-bytes") and index + 1 < args.len) {
            index += 1;
            options.max_group_bytes = try std.fmt.parseInt(usize, args[index], 10);
        } else return error.InvalidArgument;
    }
    const file = try std.Io.Dir.cwd().openFile(init.io, args[1], .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    const records = try zparq.RecordBatchReader.init(init.gpa, &reader, .{});
    var stream = zparq.arrow.exportRecordStream(records) catch |err| {
        var owned = records;
        owned.deinit();
        return err;
    };
    defer if (stream.release) |release| release(&stream);
    var schema: zparq.arrow.Schema = .{};
    if (stream.get_schema.?(&stream, &schema) != 0) return error.StreamFailed;
    defer if (schema.release) |release| release(&schema);

    const discard = std.mem.eql(u8, args[2], "--discard");
    const destination = if (discard) null else try std.Io.Dir.cwd().createFile(init.io, args[2], .{ .exclusive = true });
    defer if (destination) |output| output.close(init.io);
    var buffer: [65_536]u8 = undefined;
    var sink: std.Io.File.Writer = undefined;
    var counting = std.Io.Writer.Discarding.init(&buffer);
    if (destination) |output| sink = output.writerStreaming(init.io, &buffer);
    var writer = try zparq.writer.RecordWriter.init(init.gpa, if (discard) &counting.writer else &sink.interface, &schema, options);
    defer writer.deinit();
    try writer.writeStream(&stream);
    try writer.finish();
    if (discard) {
        var text: [128]u8 = undefined;
        var stdout = std.Io.File.stdout().writerStreaming(init.io, &text);
        try stdout.interface.print("rows={d} bytes={d}\n", .{ reader.metadata.num_rows, counting.fullCount() });
        try stdout.interface.flush();
    }
}
