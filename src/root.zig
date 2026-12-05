//! Native Parquet leaf and record reading, writing, Arrow C Data exchange, and
//! Arrow IPC.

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
const arrow_mod = @import("arrow.zig");

/// Arrow C Data types and the exchange functions. The rest of `arrow.zig` is internal.
pub const arrow = struct {
    pub const Array = arrow_mod.Array;
    pub const Schema = arrow_mod.Schema;
    pub const Stream = arrow_mod.Stream;
    pub const Export = arrow_mod.Export;
    pub const Records = arrow_mod.Records;
    pub const exportBatch = arrow_mod.exportBatch;
    pub const importArray = arrow_mod.importArray;
    pub const exportRecordStream = arrow_mod.exportRecordStream;
};
pub const ipc = @import("ipc.zig");
const predicate_mod = @import("predicate.zig");

/// The filter terms that `RecordBatchReaderOptions.filter` takes. The rest of
/// `predicate.zig` is internal.
pub const predicate = struct {
    pub const Literal = predicate_mod.Literal;
    pub const Range = predicate_mod.Range;
    pub const Op = predicate_mod.Op;
    pub const Term = predicate_mod.Term;
    pub const Error = predicate_mod.Error;
};
pub const writer = @import("writer.zig");
pub const readRowGroup = @import("record_batch.zig").readRowGroup;
pub const readRowGroupFields = @import("record_batch.zig").readRowGroupFields;
pub const RowGroupError = @import("record_batch.zig").RowGroupError;

pub const Reader = reader.Reader;
pub const ReaderOptions = reader.ReaderOptions;
pub const OpenError = reader.OpenError;
pub const FileOpenError = reader.FileOpenError;
pub const openBuffer = reader.openBuffer;
pub const openFile = reader.openFile;
pub const openFileRegion = reader.openFileRegion;
pub const ReadColumnOptions = reader.ReadColumnOptions;
pub const ReadError = reader.ReadError;
pub const ColumnChunk = batch.ColumnChunk;
pub const Layout = batch.Layout;
pub const ColumnCursor = @import("stream.zig").ColumnCursor;
pub const ColumnCursorOptions = @import("stream.zig").ColumnCursorOptions;
pub const ColumnView = @import("stream.zig").ColumnView;
pub const ColumnDictionary = @import("stream.zig").ColumnDictionary;
pub const RecordBatchReader = @import("record_batch.zig").RecordBatchReader;
pub const RecordBatch = @import("record_batch.zig").RecordBatch;
pub const RecordBatchReaderOptions = @import("record_batch.zig").RecordBatchReaderOptions;
pub const RowRange = @import("record_batch.zig").RowRange;

pub const PhysicalType = metadata.PhysicalType;
pub const LogicalType = metadata.LogicalType;
pub const ConvertedType = metadata.ConvertedType;
pub const Repetition = metadata.Repetition;
pub const Encoding = metadata.Encoding;
pub const Codec = metadata.Codec;

test {
    _ = @import("encoding/delta.zig");
    _ = @import("logical.zig");
    _ = @import("record_test.zig");
    _ = @import("writer_stats.zig");
    _ = @import("page_index.zig");
    std.testing.refAllDecls(@This());
    std.testing.refAllDecls(batch);
    std.testing.refAllDecls(bits);
    std.testing.refAllDecls(codec);
    std.testing.refAllDecls(@import("crc32.zig"));
    std.testing.refAllDecls(@import("levels.zig"));
    std.testing.refAllDecls(@import("memory.zig"));
    std.testing.refAllDecls(@import("short_key.zig"));
    std.testing.refAllDecls(@import("utf8.zig"));
    std.testing.refAllDecls(decode);
    std.testing.refAllDecls(dictionary);
    std.testing.refAllDecls(metadata);
    std.testing.refAllDecls(plain);
    std.testing.refAllDecls(predicate_mod);
    std.testing.refAllDecls(page);
    std.testing.refAllDecls(reader);
    std.testing.refAllDecls(@import("record_writer.zig"));
    std.testing.refAllDecls(rle);
    std.testing.refAllDecls(thrift);
    std.testing.refAllDecls(writer);
}
