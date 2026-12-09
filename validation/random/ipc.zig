//! Arrow IPC streams and files of a case's table, written, read back, and compared.

const std = @import("std");
const zparq = @import("zparq");

const read = @import("read.zig");
const write = @import("write.zig");
const Case = @import("case.zig").Case;

const Sink = std.Io.Writer;
const FileWriter = zparq.ipc.FileWriter;
const StreamWriter = zparq.ipc.StreamWriter;

/// Writes the source with `Writer`, which is that of streams or that of files.
pub fn writeSource(case: *Case, comptime Writer: type, sink: *Sink) !void {
    var writer = try Writer.init(case.gpa, sink, case.source.schema, .{ .compression = chooseCodec(case) });
    defer writer.deinit();
    try case.source.write(case, &writer, &.{});
}

fn chooseCodec(case: *Case) ?zparq.ipc.BodyCodec {
    return ([_]?zparq.ipc.BodyCodec{ null, .lz4_frame, .zstd })[case.random.uintLessThan(usize, 3)];
}

/// Writes the records that a stream over `reader` gives, some fields of them as dictionaries.
fn writeRecords(case: *Case, comptime Writer: type, reader: *const zparq.Reader, options: zparq.RecordBatchReaderOptions, sink: *Sink) !void {
    var stream = try write.exportRecords(case, reader, options);
    defer stream.release.?(&stream);
    var schema = try write.schemaOf(&stream);
    defer schema.release.?(&schema);
    var writer = try Writer.init(case.gpa, sink, &schema, .{ .compression = chooseCodec(case) });
    defer writer.deinit();
    try writer.writeStream(&stream);
    try writer.finish();
}

/// The source, or records of `parquet`, as a file or a stream.
pub fn compare(case: *Case, parquet: *const zparq.Reader, written: []const u8) !void {
    var bytes: Sink.Allocating = .init(case.gpa);
    defer bytes.deinit();
    const file = case.random.boolean();
    const form = if (file) "file" else "stream";
    var reading: read.Reading = try .everything(case);
    if (case.random.boolean()) {
        reading.typed = true;
        try case.at("Arrow IPC {s}", .{form});
        try if (file) writeSource(case, FileWriter, &bytes.writer) else writeSource(case, StreamWriter, &bytes.writer);
    } else {
        reading = try .choose(case, parquet);
        // A stream over C data has one error for all that fails.
        reading.options.max_output_bytes = 8 << 20;
        try case.at("{s}read and written as an Arrow IPC {s} ({s})", .{ written, form, try reading.describe(case) });
        if (file) writeRecords(case, FileWriter, parquet, reading.options, &bytes.writer) catch |err| {
            // A file has one dictionary for a field, and each row group its own.
            return if (err == error.DictionaryReplacement and reading.options.dictionary_fields.len > 0) {} else err;
        } else try writeRecords(case, StreamWriter, parquet, reading.options, &bytes.writer);
    }
    if (file) {
        var reader = try zparq.ipc.FileReader.openBuffer(case.gpa, bytes.written(), .{});
        defer reader.deinit();
        return read.compareArrays(case, &reader, reading);
    }
    var input: std.Io.Reader = .fixed(bytes.written());
    var reader = try zparq.ipc.StreamReader.init(case.gpa, &input, .{});
    defer reader.deinit();
    return read.compareArrays(case, &reader, reading);
}
