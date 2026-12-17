//! The table of a case as an Arrow IPC stream or file: its source, or records of a file, some
//! fields of them as dictionaries.

const std = @import("std");
const zparq = @import("zparq");

const read = @import("read.zig");
const support = @import("../support.zig");
const Case = @import("case.zig").Case;

const Sink = std.Io.Writer;
const ipc = zparq.ipc;

pub fn writeSource(case: *Case, comptime Writer: type, sink: *Sink) !void {
    var writer: Writer = try .init(case.gpa, sink, case.source.schema, .{ .compression = chooseCodec(case) });
    defer writer.deinit();
    try case.source.write(case, &writer, &.{});
}

fn chooseCodec(case: *Case) ?ipc.BodyCodec {
    return ([_]?ipc.BodyCodec{ null, .lz4_frame, .zstd })[case.random.uintLessThan(usize, 3)];
}

fn writeRecords(case: *Case, comptime Writer: type, reader: *const zparq.Reader, options: zparq.RecordBatchReaderOptions, sink: *Sink) !void {
    var stream = try support.streamOf(try zparq.RecordBatchReader.init(case.gpa, reader, options));
    defer stream.release.?(&stream);
    var schema = try support.schemaOf(&stream);
    defer schema.release.?(&schema);
    var writer: Writer = try .init(case.gpa, sink, &schema, .{ .compression = chooseCodec(case) });
    defer writer.deinit();
    try writer.writeStream(&stream);
    try writer.finish();
}

pub fn compare(case: *Case, parquet: *const zparq.Reader, written: []const u8) !void {
    return if (case.random.boolean()) compareAs(case, .file, parquet, written) else compareAs(case, .stream, parquet, written);
}

fn compareAs(case: *Case, comptime form: enum { file, stream }, parquet: *const zparq.Reader, written: []const u8) !void {
    const Writer = if (form == .file) ipc.FileWriter else ipc.StreamWriter;
    var bytes: Sink.Allocating = .init(case.gpa);
    defer bytes.deinit();
    var reading: read.Reading = try .everything(case);
    if (case.random.boolean()) {
        reading.typed = true;
        try case.at("Arrow IPC {t}", .{form});
        try writeSource(case, Writer, &bytes.writer);
    } else {
        reading = try .choose(case, parquet);
        reading.options.max_output_bytes = read.ample_output_bytes;
        try case.at("{s}read and written as an Arrow IPC {t} ({s})", .{ written, form, try reading.describe(case) });
        const one_dictionary_for_all_groups = form == .file and reading.options.dictionary_fields.len > 0;
        writeRecords(case, Writer, parquet, reading.options, &bytes.writer) catch |err| {
            return if (@as(anyerror, err) == error.DictionaryReplacement and one_dictionary_for_all_groups) {} else err;
        };
    }
    var input: std.Io.Reader = .fixed(bytes.written());
    var reader = try if (form == .file) ipc.FileReader.openBuffer(case.gpa, bytes.written(), .{}) else ipc.StreamReader.init(case.gpa, &input, .{});
    defer reader.deinit();
    return read.compareArrays(case, &reader, reading);
}
