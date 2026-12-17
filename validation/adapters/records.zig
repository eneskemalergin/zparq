//! Two commands that write the records of a Parquet file by a `RecordWriter`. `record-write`
//! hands them over as they are read, and `table` when all have been read, for the time and the
//! memory of a write alone.
//!
//! Without DEST, `table` ends when it has read, so that this time can be taken away from that of
//! a write. With DEST, it prints the bytes of the file, and by how many KiB the write raised the
//! peak memory of the process above the table. Unlike the other commands, it writes over a file.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("../support.zig");

const Init = std.process.Init;
const Io = std.Io;
const writers = zparq.writer;

pub const commands = [_]support.Command{
    .{ .name = "record-write", .run = write, .usage =
    \\SOURCE DEST|--discard [OPTION...]
    \\  --zstd, --snappy, --uncompressed
    \\  --level N           the level of the codec
    \\  --auto-encodings    the smallest encoding for each column chunk
    \\  --dictionaries      a dictionary for every type, whether it pays or not
    \\  --v2                data pages of version 2
    \\  --page-rows N       the most rows of a page
    \\  --group-rows N      the most rows of a row group
    \\  --column PATH ENCODING|none CODEC|none LEVEL|none
    \\                      settings of one leaf column
    \\  --sorted N          says that the rows rise by leaf column N
    \\  --keep-metadata     copies the key-value metadata of the source
    },
    .{ .name = "table", .run = table, .usage = "SOURCE [DEST] [--codec CODEC] [--level N] [--auto-encodings]" },
};

const Options = struct {
    discard: bool = false,
    zstd: bool = false,
    snappy: bool = false,
    uncompressed: bool = false,
    level: ?i32 = null,
    auto_encodings: bool = false,
    dictionaries: bool = false,
    v2: bool = false,
    page_rows: usize = (writers.WriterOptions{}).max_page_rows,
    group_rows: usize = (writers.RecordWriterOptions{}).max_group_rows,
    column: std.ArrayList(struct { path: []const u8, encoding: ?zparq.Encoding, codec: ?zparq.Codec, level: ?i32 }) = .empty,
    sorted: std.ArrayList(usize) = .empty,
    keep_metadata: bool = false,
};

fn write(init: Init, args: *support.Arguments, out: *Io.Writer) !u8 {
    const arena = init.arena.allocator();
    const options = try args.options(Options);
    var input: support.Input = try .open(init, try args.take([]const u8));
    defer input.close();
    const path = if (options.discard) null else try args.take([]const u8);
    const columns = try arena.alloc(writers.ColumnOptions, options.column.items.len);
    for (columns, options.column.items) |*column, given| column.* = .{ .path = given.path, .encoding = given.encoding, .compression = given.codec, .compression_level = given.level };
    const order = try arena.alloc(zparq.metadata.SortingColumn, options.sorted.items.len);
    for (order, options.sorted.items) |*sorted, leaf| sorted.* = .{ .column = leaf };

    var stream = try support.streamOf(try zparq.RecordBatchReader.init(init.gpa, &input.reader, .{}));
    defer stream.release.?(&stream);
    var schema = try support.schemaOf(&stream);
    defer schema.release.?(&schema);
    var output: support.Output = .{ .io = init.io };
    const sink = try output.open(path);
    defer output.close();
    var writer: writers.RecordWriter = try .init(init.gpa, sink, &schema, .{ .max_group_rows = options.group_rows, .writer = .{
        .compression = if (options.uncompressed) .uncompressed else if (options.snappy) .snappy else .zstd,
        .compression_level = options.level,
        .encodings = if (options.auto_encodings) .auto else .{},
        .dictionary = if (options.dictionaries) .all else .auto,
        .page_version = if (options.v2) .v2 else .v1,
        .max_page_rows = options.page_rows,
        .columns = columns,
        .sorting_columns = order,
    } });
    defer writer.deinit();
    try writer.writeStream(&stream);
    if (options.keep_metadata) for (input.reader.metadata.key_value_metadata) |pair| try writer.setKeyValue(pair.key, pair.value);
    try writer.finish();
    try output.report(out, input.reader.metadata.num_rows);
    return 0;
}

fn table(init: Init, args: *support.Arguments, out: *Io.Writer) !u8 {
    const options = try args.options(struct { codec: zparq.Codec = .zstd, level: ?i32 = null, auto_encodings: bool = false });
    var input: support.Input = try .open(init, try args.take([]const u8));
    defer input.close();
    var stream: zparq.RecordBatchReader = try .init(init.gpa, &input.reader, .{});
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    var arrays: std.ArrayList(zparq.arrow.Array) = .empty;
    defer {
        for (arrays.items) |*array| array.release.?(array);
        arrays.deinit(init.gpa);
    }
    while (try stream.nextArray()) |array| try arrays.append(init.gpa, array);
    const path = args.next() orelse return 0;

    const before = try startPeak(init.io);
    const file = try Io.Dir.cwd().createFile(init.io, path, .{});
    defer file.close(init.io);
    var buffer: [65_536]u8 = undefined;
    var sink = file.writerStreaming(init.io, &buffer);
    var writer: writers.RecordWriter = try .init(init.gpa, &sink.interface, &schema, .{
        .max_group_rows = 1 << 20,
        .max_group_bytes = std.math.maxInt(usize),
        .writer = .{ .compression = options.codec, .compression_level = options.level, .encodings = if (options.auto_encodings) .auto else .{} },
    });
    defer writer.deinit();
    for (arrays.items) |*array| try writer.writeArray(array);
    try writer.finish();
    const peak = try memoryKib(init.io, "VmHWM:");
    try out.print("bytes={d} added_kib={d}\n", .{ try file.length(init.io), peak -| before });
    return 0;
}

extern fn malloc_trim(pad: usize) c_int;

fn startPeak(io: Io) !usize {
    _ = malloc_trim(0);
    const references = try Io.Dir.cwd().openFile(io, "/proc/self/clear_refs", .{ .mode = .write_only });
    defer references.close(io);
    try references.writeStreamingAll(io, "5");
    return memoryKib(io, "VmRSS:");
}

fn memoryKib(io: Io, name: []const u8) !usize {
    var buffer: [8192]u8 = undefined;
    const file = try Io.Dir.cwd().openFile(io, "/proc/self/status", .{});
    defer file.close(io);
    var words = std.mem.tokenizeAny(u8, buffer[0..try file.readStreaming(io, &.{&buffer})], " \t\n");
    while (words.next()) |word| if (support.is(word, name)) break;
    return std.fmt.parseInt(usize, words.next() orelse return error.NotFound, 10);
}
