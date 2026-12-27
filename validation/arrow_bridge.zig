//! A C library that lets the Python checks exchange Arrow arrays with zparq over the C stream
//! interface: a file as a stream, a stream as a file, and a copy of a single array.
//!
//! Each function returns null, or the name of the error. The stream of a file owns the file, and
//! its arrays stay valid without the stream. The caller keeps ownership of the streams and arrays
//! that it passes in. Every allocation is a separate mapping, so using freed memory crashes the
//! process.

const std = @import("std");
const zparq = @import("zparq");

const Ceiling = @import("ledger.zig").Ceiling;
const support = @import("support.zig");

const Array = zparq.arrow.Array;
const Io = std.Io;
const Schema = zparq.arrow.Schema;
const Stream = zparq.arrow.Stream;
const ipc = zparq.ipc;

var ceiling: Ceiling = .{ .child = std.heap.page_allocator };
const gpa = ceiling.allocator();

var single_threaded: Io.Threaded = .init_single_threaded;
var open_files: std.AutoHashMapUnmanaged(*anyopaque, *OpenFile) = .empty;

const Form = enum(c_int) { plain, dictionary, view, large };

const OpenFile = struct {
    file: Io.File,
    bytes: []const u8 = &.{},
    input: Io.Reader = undefined,
    reader: ?zparq.Reader = null,
    release: *const fn (*Stream) callconv(.c) void = undefined,

    fn close(open: *OpenFile) void {
        if (open.reader) |*reader| reader.deinit();
        gpa.free(open.bytes);
        open.file.close(single_threaded.io());
        gpa.destroy(open);
    }

    fn stream(open: *OpenFile, path: []const u8, form: Form, rows: usize, fields: []const usize) !Stream {
        const io = single_threaded.io();
        var magic: [6]u8 = undefined;
        if (try open.file.readPositionalAll(io, &magic, 0) >= 4 and std.mem.startsWith(u8, &magic, "PAR1")) {
            open.reader = try zparq.openFile(gpa, io, open.file, .{});
            const reader = &open.reader.?;
            const strings = try flatByteArrays(reader, fields);
            defer gpa.free(strings);
            var options: zparq.RecordBatchReaderOptions = .{ .fields = fields, .large_offsets = form == .large };
            if (rows > 0) options.max_rows = rows;
            if (form == .dictionary) options.dictionary_fields = strings;
            if (form == .view) options.view_fields = strings;
            return support.streamOf(try zparq.RecordBatchReader.init(gpa, reader, options));
        }
        open.bytes = try Io.Dir.cwd().readFileAlloc(io, path, gpa, .unlimited);
        if (std.mem.eql(u8, &magic, "ARROW1")) return support.streamOf(try ipc.FileReader.openBuffer(gpa, open.bytes));
        open.input = .fixed(open.bytes);
        return support.streamOf(try ipc.StreamReader.init(gpa, &open.input));
    }
};

fn flatByteArrays(reader: *const zparq.Reader, selected: []const usize) ![]const usize {
    var found: std.ArrayList(usize) = .empty;
    errdefer found.deinit(gpa);
    var fields: support.Fields = .{ .columns = reader.metadata.columns };
    while (fields.next()) |field| {
        const leaf = field.leaves[0];
        if (leaf.path.len > 1 or leaf.max_repetition_level > 0 or leaf.physical_type != .byte_array or reader.metadata.schema[leaf.node].converted_type == .decimal) continue;
        if (selected.len == 0 or std.mem.indexOfScalar(usize, selected, field.number) != null) try found.append(gpa, field.number);
    }
    return found.toOwnedSlice(gpa);
}

export fn zparq_open(path: [*:0]const u8, form: Form, rows: usize, fields: [*]const usize, count: usize, stream: *Stream) ?[*:0]const u8 {
    stream.* = openStream(std.mem.span(path), form, rows, fields[0..count]) catch |err| return @errorName(err);
    return null;
}

fn openStream(path: []const u8, form: Form, rows: usize, fields: []const usize) !Stream {
    const open = try gpa.create(OpenFile);
    open.* = .{ .file = Io.Dir.cwd().openFile(single_threaded.io(), path, .{}) catch |err| {
        gpa.destroy(open);
        return err;
    } };
    errdefer open.close();
    try open_files.ensureUnusedCapacity(gpa, 1);
    var stream = try open.stream(path, form, rows, fields);
    open.release = stream.release.?;
    open_files.putAssumeCapacity(stream.private_data.?, open);
    stream.release = releaseStream;
    return stream;
}

fn releaseStream(stream: *Stream) callconv(.c) void {
    const open = open_files.fetchRemove(stream.private_data.?).?.value;
    open.release(stream);
    open.close();
}

const Kind = enum(c_int) { parquet, stream, file };
const Codec = enum(c_int) { none, zstd, lz4_frame };

export fn zparq_write(stream: *Stream, path: [*:0]const u8, kind: Kind, codec: Codec) ?[*:0]const u8 {
    writeStream(stream, std.mem.span(path), kind, codec) catch |err| return @errorName(err);
    return null;
}

fn writeStream(stream: *Stream, path: []const u8, kind: Kind, codec: Codec) !void {
    var schema = try support.schemaOf(stream);
    defer schema.release.?(&schema);
    var output: support.Output = .{ .io = single_threaded.io() };
    const sink = try output.open(path);
    defer output.close();
    const body: ?ipc.BodyCodec = switch (codec) {
        .none => null,
        .zstd => .zstd,
        .lz4_frame => .lz4_frame,
    };
    switch (kind) {
        .parquet => try writeAll(try zparq.writer.RecordWriter.init(gpa, sink, &schema, .{}), stream),
        .stream => try writeAll(try ipc.StreamWriter.init(gpa, sink, &schema, .{ .compression = body }), stream),
        .file => try writeAll(try ipc.FileWriter.init(gpa, sink, &schema, .{ .compression = body }), stream),
    }
}

fn writeAll(new: anytype, stream: *Stream) !void {
    var writer = new;
    defer writer.deinit();
    try writer.writeStream(stream);
    try writer.finish();
}

export fn zparq_copy(array: *const Array, schema: *const Schema, array_out: *Array, schema_out: *Schema) ?[*:0]const u8 {
    var batch = zparq.arrow.importArray(gpa, array, schema) catch |err| return @errorName(err);
    defer batch.deinit(gpa);
    const copy = zparq.arrow.exportBatch(gpa, &batch, "value") catch |err| return @errorName(err);
    array_out.* = copy.array;
    schema_out.* = copy.schema;
    return null;
}
