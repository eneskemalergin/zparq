//! Rewrites a file through the record writer: every field of the source is read
//! as the reader's Arrow stream, and the stream is written back as Parquet.
//! The destination must not exist. `--discard` writes to a counting sink and
//! prints the rows and bytes, for timing. `--bare` turns off the codec, statistics,
//! the page index, and the dictionary, the configuration of the Arrow C++ rewrite
//! it is compared with. `--page-rows N`, `--v2`, `--uncompressed`, `--snappy`, `--zstd`,
//! `--level N`, `--dictionaries` (for every type, whether they pay or not), and
//! `--auto-encodings` set the pages, `--column PATH ENCODING` the encoding of one leaf,
//! `--column-codec PATH CODEC LEVEL` its codec, with a level or `-`, `--sorted LEAF`
//! declares an ascending order, and `--keep-metadata` copies the source's key-value
//! metadata.

const std = @import("std");
const zparq = @import("zparq");

/// `args[0]` is the command name; the operands follow it.
pub fn run(init: std.process.Init, args: []const []const u8) !void {
    if (args.len < 3) return error.InvalidArgument;
    var options: zparq.writer.RecordWriterOptions = .{};
    var columns: std.ArrayList(zparq.writer.ColumnOptions) = .empty;
    defer columns.deinit(init.gpa);
    var sorting: std.ArrayList(zparq.metadata.SortingColumn) = .empty;
    defer sorting.deinit(init.gpa);
    var keep_metadata = false;
    var index: usize = 3;
    while (index < args.len) : (index += 1) {
        if (std.mem.eql(u8, args[index], "--bare")) {
            options.writer.compression = .uncompressed;
            options.writer.statistics = false;
            options.writer.page_index = false;
            options.writer.dictionary = .off;
        } else if (std.mem.eql(u8, args[index], "--v2")) {
            options.writer.page_version = .v2;
        } else if (std.mem.eql(u8, args[index], "--uncompressed")) {
            options.writer.compression = .uncompressed;
        } else if (std.mem.eql(u8, args[index], "--snappy")) {
            options.writer.compression = .snappy;
        } else if (std.mem.eql(u8, args[index], "--zstd")) {
            options.writer.compression = .zstd;
        } else if (std.mem.eql(u8, args[index], "--dictionaries")) {
            options.writer.dictionary = .all;
        } else if (std.mem.eql(u8, args[index], "--auto-encodings")) {
            options.writer.encodings = .auto;
        } else if (std.mem.eql(u8, args[index], "--level") and index + 1 < args.len) {
            index += 1;
            options.writer.compression_level = try std.fmt.parseInt(i32, args[index], 10);
        } else if (std.mem.eql(u8, args[index], "--keep-metadata")) {
            keep_metadata = true;
        } else if (std.mem.eql(u8, args[index], "--page-rows") and index + 1 < args.len) {
            index += 1;
            options.writer.max_page_rows = try std.fmt.parseInt(usize, args[index], 10);
        } else if (std.mem.eql(u8, args[index], "--sorted") and index + 1 < args.len) {
            index += 1;
            try sorting.append(init.gpa, .{ .column = try std.fmt.parseInt(usize, args[index], 10) });
        } else if (std.mem.eql(u8, args[index], "--column") and index + 2 < args.len) {
            (try settings(&columns, init.gpa, args[index + 1])).encoding = std.meta.stringToEnum(zparq.Encoding, args[index + 2]) orelse return error.InvalidArgument;
            index += 2;
        } else if (std.mem.eql(u8, args[index], "--column-codec") and index + 3 < args.len) {
            const column = try settings(&columns, init.gpa, args[index + 1]);
            column.compression = std.meta.stringToEnum(zparq.Codec, args[index + 2]) orelse return error.InvalidArgument;
            if (!std.mem.eql(u8, args[index + 3], "-")) column.compression_level = try std.fmt.parseInt(i32, args[index + 3], 10);
            index += 3;
        } else if (std.mem.eql(u8, args[index], "--group-rows") and index + 1 < args.len) {
            index += 1;
            options.max_group_rows = try std.fmt.parseInt(usize, args[index], 10);
        } else if (std.mem.eql(u8, args[index], "--group-bytes") and index + 1 < args.len) {
            index += 1;
            options.max_group_bytes = try std.fmt.parseInt(usize, args[index], 10);
        } else return error.InvalidArgument;
    }
    options.writer.columns = columns.items;
    options.writer.sorting_columns = sorting.items;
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
    if (keep_metadata) for (reader.metadata.key_value_metadata) |pair| try writer.setKeyValue(pair.key, pair.value);
    try writer.finish();
    if (discard) {
        var text: [128]u8 = undefined;
        var stdout = std.Io.File.stdout().writerStreaming(init.io, &text);
        try stdout.interface.print("rows={d} bytes={d}\n", .{ reader.metadata.num_rows, counting.fullCount() });
        try stdout.interface.flush();
    }
}

/// The settings of the leaf at `path`, added if there are none yet.
fn settings(columns: *std.ArrayList(zparq.writer.ColumnOptions), gpa: std.mem.Allocator, path: []const u8) !*zparq.writer.ColumnOptions {
    for (columns.items) |*column| if (std.mem.eql(u8, column.path, path)) return column;
    try columns.append(gpa, .{ .path = path });
    return &columns.items[columns.items.len - 1];
}
