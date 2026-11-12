//! Native Parquet leaf and record reading, writing, and Arrow C Data exchange.

const std = @import("std");

const batch = @import("batch.zig");
const bits = @import("bits.zig");
const codec = @import("codec.zig");
const decode = @import("decode.zig");
const dictionary = @import("encoding/dictionary.zig");
const page = @import("page.zig");
const plain = @import("encoding/plain.zig");
const reader = @import("reader.zig");
const rle = @import("rle.zig");
const thrift = @import("thrift.zig");

/// The package version, from build.zig.zon. Written files name it in
/// `created_by` as `zparq version X.Y.Z`.
pub const version: []const u8 = @import("build_options").version;

pub const metadata = @import("metadata.zig");
pub const arrow = @import("arrow.zig");
pub const ipc = @import("ipc.zig");
pub const predicate = @import("predicate.zig");
pub const writer = @import("writer.zig");
pub const readRowGroup = @import("record_batch.zig").readRowGroup;
pub const readRowGroupColumns = @import("record_batch.zig").readRowGroupColumns;
pub const RowGroupError = @import("record_batch.zig").RowGroupError;

pub const Reader = reader.Reader;
pub const ReaderOptions = reader.ReaderOptions;
pub const OpenError = reader.OpenError;
pub const FileOpenError = reader.FileOpenError;
pub const openBuffer = reader.openBuffer;
pub const openFile = reader.openFile;
pub const ReadColumnOptions = reader.ReadColumnOptions;
pub const ReadError = reader.ReadError;
pub const ColumnChunk = batch.ColumnChunk;
pub const Layout = batch.Layout;
pub const ColumnCursor = @import("stream.zig").ColumnCursor;
pub const ColumnCursorOptions = @import("stream.zig").ColumnCursorOptions;
pub const ColumnView = @import("stream.zig").View;
pub const ColumnDictionary = @import("stream.zig").ColumnDictionary;
pub const RecordBatchReader = @import("record_batch.zig").RecordBatchReader;
pub const RecordBatch = @import("record_batch.zig").RecordBatch;
pub const RecordBatchReaderOptions = @import("record_batch.zig").RecordBatchReaderOptions;
pub const RecordWriter = @import("record_writer.zig").RecordWriter;
pub const RecordWriterOptions = @import("record_writer.zig").RecordWriterOptions;

pub const PhysicalType = metadata.PhysicalType;
pub const LogicalType = metadata.LogicalType;
pub const ConvertedType = metadata.ConvertedType;
pub const Repetition = metadata.Repetition;
pub const Encoding = metadata.Encoding;
pub const Codec = metadata.Codec;

test {
    _ = @import("encoding/delta.zig");
    _ = @import("logical.zig");
    std.testing.refAllDecls(@This());
    std.testing.refAllDecls(batch);
    std.testing.refAllDecls(bits);
    std.testing.refAllDecls(codec);
    std.testing.refAllDecls(@import("crc32.zig"));
    std.testing.refAllDecls(decode);
    std.testing.refAllDecls(dictionary);
    std.testing.refAllDecls(metadata);
    std.testing.refAllDecls(plain);
    std.testing.refAllDecls(predicate);
    std.testing.refAllDecls(page);
    std.testing.refAllDecls(reader);
    std.testing.refAllDecls(@import("record_writer.zig"));
    std.testing.refAllDecls(rle);
    std.testing.refAllDecls(thrift);
    std.testing.refAllDecls(writer);
}
