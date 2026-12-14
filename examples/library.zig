//! A shared library that hands the rows of a Parquet file to another language as an Arrow C
//! stream. `read_library.py` reads it with PyArrow, and DuckDB, Polars, and R take the same stream.

const std = @import("std");
const zparq = @import("zparq");

const gpa = std.heap.c_allocator;
/// The file calls of one thread; zparq starts none of its own.
var threaded: std.Io.Threaded = .init_single_threaded;

/// An open file and its reader, which the stream reads from. Close it after the stream.
const Source = struct { file: std.Io.File, reader: zparq.Reader };

/// Opens a file and fills `stream` with its rows. Returns null when that fails.
export fn parquet_open(path: [*:0]const u8, stream: *zparq.arrow.Stream) ?*Source {
    return open(std.mem.span(path), stream) catch null;
}

export fn parquet_close(source: *Source) void {
    source.reader.deinit();
    source.file.close(threaded.io());
    gpa.destroy(source);
}

fn open(path: []const u8, stream: *zparq.arrow.Stream) !*Source {
    const io = threaded.io();
    const source = try gpa.create(Source);
    errdefer gpa.destroy(source);
    source.file = try std.Io.Dir.cwd().openFile(io, path, .{});
    errdefer source.file.close(io);
    source.reader = try zparq.openFile(gpa, io, source.file, .{});
    errdefer source.reader.deinit();
    var records = try zparq.RecordBatchReader.init(gpa, &source.reader, .{});
    errdefer records.deinit();
    stream.* = try zparq.arrow.exportRecordStream(records);
    return source;
}
