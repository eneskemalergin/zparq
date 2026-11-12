//! Writes and rewrites Arrow IPC streams and files for the IPC interop check.
//!
//! `ipc-write SOURCE DEST KIND CODEC [--dictionary FIELD...] [--views FIELD...] [--large]`
//! writes a Parquet file as IPC: KIND is `stream` or `file`, and CODEC is `none`,
//! `zstd`, or `lz4`. The named fields are exported as dictionary or view arrays,
//! and `--large` exports byte arrays and lists with 64-bit offsets.
//! `ipc-rewrite SOURCE DEST KIND CODEC` reads an IPC stream or file (SOURCE's
//! kind is found from its magic) and writes it again. The destination must not
//! exist.

const std = @import("std");
const zparq = @import("zparq");

const magic = "ARROW1";

const Kind = enum { stream, file };

/// `args[0]` is the command name; the operands follow it.
pub fn run(init: std.process.Init, args: []const []const u8) !void {
    if (args.len < 5) return error.InvalidArgument;
    const kind = try parseKind(args[3]);
    const codec = try parseCodec(args[4]);
    if (std.mem.eql(u8, args[0], "ipc-write")) {
        var options: zparq.RecordBatchReaderOptions = .{};
        var dictionary: std.ArrayList(usize) = .empty;
        defer dictionary.deinit(init.gpa);
        var views: std.ArrayList(usize) = .empty;
        defer views.deinit(init.gpa);
        var index: usize = 5;
        var target: ?*std.ArrayList(usize) = null;
        while (index < args.len) : (index += 1) {
            if (std.mem.eql(u8, args[index], "--dictionary")) {
                target = &dictionary;
            } else if (std.mem.eql(u8, args[index], "--views")) {
                target = &views;
            } else if (std.mem.eql(u8, args[index], "--large")) {
                target = null;
                options.large_offsets = true;
            } else {
                const list = target orelse return error.InvalidArgument;
                try list.append(init.gpa, try std.fmt.parseInt(usize, args[index], 10));
            }
        }
        options.dictionary_fields = dictionary.items;
        options.view_fields = views.items;
        return writeParquet(init, args[1], args[2], kind, codec, options);
    }
    if (std.mem.eql(u8, args[0], "ipc-rewrite")) return rewriteIpc(init, args[1], args[2], kind, codec);
    return error.InvalidArgument;
}

fn parseKind(text: []const u8) !Kind {
    if (std.mem.eql(u8, text, "stream")) return .stream;
    if (std.mem.eql(u8, text, "file")) return .file;
    return error.InvalidArgument;
}

fn parseCodec(text: []const u8) !?zparq.ipc.BodyCodec {
    if (std.mem.eql(u8, text, "none")) return null;
    if (std.mem.eql(u8, text, "zstd")) return .zstd;
    if (std.mem.eql(u8, text, "lz4")) return .lz4_frame;
    return error.InvalidArgument;
}

fn writeParquet(init: std.process.Init, source_path: []const u8, dest_path: []const u8, kind: Kind, codec: ?zparq.ipc.BodyCodec, options: zparq.RecordBatchReaderOptions) !void {
    const file = try std.Io.Dir.cwd().openFile(init.io, source_path, .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    const records = try zparq.RecordBatchReader.init(init.gpa, &reader, options);
    var stream = zparq.arrow.exportRecordStream(records) catch |err| {
        var owned = records;
        owned.deinit();
        return err;
    };
    defer if (stream.release) |release| release(&stream);
    try writeStream(init, &stream, dest_path, kind, codec);
}

fn rewriteIpc(init: std.process.Init, source_path: []const u8, dest_path: []const u8, kind: Kind, codec: ?zparq.ipc.BodyCodec) !void {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(init.io, source_path, init.gpa, .unlimited);
    defer init.gpa.free(bytes);
    if (bytes.len >= magic.len and std.mem.eql(u8, bytes[0..magic.len], magic)) {
        var reader = try zparq.ipc.FileReader.openBuffer(init.gpa, bytes, .{});
        var stream = zparq.ipc.exportFileStream(reader) catch |err| {
            reader.deinit();
            return err;
        };
        defer if (stream.release) |release| release(&stream);
        return writeStream(init, &stream, dest_path, kind, codec);
    }
    var source = std.Io.Reader.fixed(bytes);
    const reader = try zparq.ipc.StreamReader.init(init.gpa, &source, .{});
    var stream = zparq.ipc.exportStream(reader) catch |err| {
        var owned = reader;
        owned.deinit();
        return err;
    };
    defer if (stream.release) |release| release(&stream);
    try writeStream(init, &stream, dest_path, kind, codec);
}

fn writeStream(init: std.process.Init, stream: *zparq.arrow.Stream, dest_path: []const u8, kind: Kind, codec: ?zparq.ipc.BodyCodec) !void {
    var schema: zparq.arrow.Schema = .{};
    if (stream.get_schema.?(stream, &schema) != 0) return error.StreamFailed;
    defer if (schema.release) |release| release(&schema);
    const output = try std.Io.Dir.cwd().createFile(init.io, dest_path, .{ .exclusive = true });
    defer output.close(init.io);
    var buffer: [65_536]u8 = undefined;
    var sink = output.writerStreaming(init.io, &buffer);
    switch (kind) {
        .stream => {
            var writer = try zparq.ipc.StreamWriter.init(init.gpa, &sink.interface, &schema, .{ .compression = codec });
            defer writer.deinit();
            try writer.writeStream(stream);
            try writer.finish();
        },
        .file => {
            var writer = try zparq.ipc.FileWriter.init(init.gpa, &sink.interface, &schema, .{ .compression = codec });
            defer writer.deinit();
            try writer.writeStream(stream);
            try writer.finish();
        },
    }
    try sink.interface.flush();
}
