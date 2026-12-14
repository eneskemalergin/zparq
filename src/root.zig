//! Native Parquet leaf and record reading, writing, Arrow C Data exchange, and
//! Arrow IPC.

const std = @import("std");

const batch = @import("batch.zig");
const bits = @import("bits.zig");
const codec = @import("codec.zig");
const decode = @import("decode.zig");
const dictionary = @import("encoding/dictionary.zig");
const metadata_mod = @import("metadata.zig");
const page = @import("page.zig");
const plain = @import("encoding/plain.zig");
const reader = @import("reader.zig");
const record_batch = @import("record_batch.zig");
const rle = @import("rle.zig");
const stream = @import("stream.zig");
const thrift = @import("thrift.zig");
const writer_mod = @import("writer.zig");

/// The package version, from build.zig.zon. Written files name it in
/// `created_by` as `zparq version X.Y.Z`.
pub const version: []const u8 = @import("build_options").version;

/// The types of a file's footer and of its page index, and the parsers of the bytes that
/// `Reader.indexBytes` returns. The rest of `metadata.zig` is internal.
pub const metadata = struct {
    pub const FileMetaData = metadata_mod.FileMetaData;
    pub const SchemaNode = metadata_mod.SchemaNode;
    pub const Column = metadata_mod.Column;
    pub const RowGroup = metadata_mod.RowGroup;
    pub const ColumnMetaData = metadata_mod.ColumnMetaData;
    pub const EncodingSet = metadata_mod.EncodingSet;
    pub const Statistics = metadata_mod.Statistics;
    pub const SortingColumn = metadata_mod.SortingColumn;
    pub const KeyValue = metadata_mod.KeyValue;
    pub const ColumnOrder = metadata_mod.ColumnOrder;
    pub const Decimal = metadata_mod.Decimal;
    pub const Time = metadata_mod.Time;
    pub const TimeUnit = metadata_mod.TimeUnit;
    pub const Integer = metadata_mod.Integer;
    pub const Geography = metadata_mod.Geography;
    pub const IndexLocation = metadata_mod.IndexLocation;
    pub const PageLocation = metadata_mod.PageLocation;
    pub const ColumnIndex = metadata_mod.ColumnIndex;
    pub const parseOffsetIndex = metadata_mod.parseOffsetIndex;
    pub const parseColumnIndex = metadata_mod.parseColumnIndex;
    pub const Limits = metadata_mod.Limits;
    pub const Error = metadata_mod.Error;
};
const arrow_mod = @import("arrow.zig");

/// Arrow C Data types and the exchange functions. The rest of `arrow.zig` is internal.
pub const arrow = struct {
    pub const Array = arrow_mod.Array;
    pub const Schema = arrow_mod.Schema;
    pub const Stream = arrow_mod.Stream;
    pub const Export = arrow_mod.Export;
    pub const Error = arrow_mod.Error;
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

/// The writers and their options. The rest of `writer.zig` is internal.
pub const writer = struct {
    pub const Writer = writer_mod.Writer;
    pub const WriterOptions = writer_mod.WriterOptions;
    pub const WriteError = writer_mod.WriteError;
    pub const Field = writer_mod.Field;
    pub const ColumnOptions = writer_mod.ColumnOptions;
    pub const DictionaryPolicy = writer_mod.DictionaryPolicy;
    pub const PageVersion = writer_mod.PageVersion;
    pub const Encodings = writer_mod.Encodings;
    pub const IntegerEncoding = writer_mod.IntegerEncoding;
    pub const ByteArrayEncoding = writer_mod.ByteArrayEncoding;
    pub const FloatEncoding = writer_mod.FloatEncoding;
    pub const FixedLenEncoding = writer_mod.FixedLenEncoding;
    pub const BooleanEncoding = writer_mod.BooleanEncoding;
    pub const BufferedWriter = writer_mod.BufferedWriter;
    pub const BufferedWriterOptions = writer_mod.BufferedWriterOptions;
    pub const BufferedWriteError = writer_mod.BufferedWriteError;
    pub const RecordWriter = writer_mod.RecordWriter;
    pub const RecordWriterOptions = writer_mod.RecordWriterOptions;
    pub const RecordWriteError = writer_mod.RecordWriteError;
};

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
pub const ColumnCursor = stream.ColumnCursor;
pub const ColumnCursorOptions = stream.ColumnCursorOptions;
pub const ColumnView = stream.ColumnView;
pub const ColumnDictionary = stream.ColumnDictionary;
pub const CursorError = stream.Error;
pub const RecordBatchReader = record_batch.RecordBatchReader;
pub const RecordBatch = record_batch.RecordBatch;
pub const RecordBatchReaderOptions = record_batch.RecordBatchReaderOptions;
pub const RowRange = record_batch.RowRange;
pub const RecordBatchError = record_batch.Error;
pub const readRowGroup = record_batch.readRowGroup;
pub const readRowGroupFields = record_batch.readRowGroupFields;

pub const PhysicalType = metadata_mod.PhysicalType;
pub const LogicalType = metadata_mod.LogicalType;
pub const ConvertedType = metadata_mod.ConvertedType;
pub const Repetition = metadata_mod.Repetition;
pub const Encoding = metadata_mod.Encoding;
pub const Codec = metadata_mod.Codec;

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
    std.testing.refAllDecls(metadata_mod);
    std.testing.refAllDecls(plain);
    std.testing.refAllDecls(predicate_mod);
    std.testing.refAllDecls(page);
    std.testing.refAllDecls(reader);
    std.testing.refAllDecls(@import("record_writer.zig"));
    std.testing.refAllDecls(rle);
    std.testing.refAllDecls(thrift);
    std.testing.refAllDecls(writer_mod);
}
