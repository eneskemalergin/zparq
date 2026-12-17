//! Two commands that write Arrow IPC streams and files. `ipc-write` writes the records of a
//! Parquet file, and `ipc-rewrite` what an IPC stream or file holds. The first bytes of a source
//! say which of the two it is.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("../support.zig");

const Io = std.Io;
const ipc = zparq.ipc;

pub const commands = [_]support.Command{
    .{ .name = "ipc-write", .run = write, .usage =
    \\SOURCE DEST stream|file none|lz4_frame|zstd [OPTION...]
    \\  --dictionary 0,3    these fields as dictionary arrays
    \\  --views 0,3         these fields as view arrays
    \\  --large             byte arrays and lists with 64-bit offsets
    },
    .{ .name = "ipc-rewrite", .run = rewrite, .usage = "SOURCE DEST stream|file none|lz4_frame|zstd" },
};

fn write(init: std.process.Init, args: *support.Arguments, _: *Io.Writer) !u8 {
    const options = try args.options(struct { dictionary: []const usize = &.{}, views: []const usize = &.{}, large: bool = false });
    var input: support.Input = try .open(init, try args.take([]const u8));
    defer input.close();
    var stream = try support.streamOf(try zparq.RecordBatchReader.init(init.gpa, &input.reader, .{
        .dictionary_fields = options.dictionary,
        .view_fields = options.views,
        .large_offsets = options.large,
    }));
    defer stream.release.?(&stream);
    return writeStream(init, args, &stream);
}

fn rewrite(init: std.process.Init, args: *support.Arguments, _: *Io.Writer) !u8 {
    const bytes = try Io.Dir.cwd().readFileAlloc(init.io, try args.take([]const u8), init.gpa, .unlimited);
    defer init.gpa.free(bytes);
    var source: Io.Reader = .fixed(bytes);
    var stream = if (std.mem.startsWith(u8, bytes, "ARROW1"))
        try support.streamOf(try ipc.FileReader.openBuffer(init.gpa, bytes, .{}))
    else
        try support.streamOf(try ipc.StreamReader.init(init.gpa, &source, .{}));
    defer stream.release.?(&stream);
    return writeStream(init, args, &stream);
}

fn writeStream(init: std.process.Init, args: *support.Arguments, stream: *zparq.arrow.Stream) !u8 {
    const path = try args.take([]const u8);
    const kind = try args.take(enum { stream, file });
    const codec = try args.take(?ipc.BodyCodec);
    var schema = try support.schemaOf(stream);
    defer schema.release.?(&schema);
    var output: support.Output = .{ .io = init.io };
    const sink = try output.open(path);
    defer output.close();
    switch (kind) {
        inline else => |form| {
            const Writer = if (form == .file) ipc.FileWriter else ipc.StreamWriter;
            var writer: Writer = try .init(init.gpa, sink, &schema, .{ .compression = codec });
            defer writer.deinit();
            try writer.writeStream(stream);
            try writer.finish();
        },
    }
    return 0;
}
