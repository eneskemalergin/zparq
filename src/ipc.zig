//! Arrow IPC: the stream format that Arrow implementations exchange over a byte
//! stream, written from and read into the Arrow C Data descriptors that
//! `arrow.zig` defines.
//!
//! `StreamWriter` takes the same input as `RecordWriter`: a struct schema and
//! struct arrays of rows. Each array becomes one record batch, and the stream
//! ends with the end-of-stream marker. Buffers are written as they are in
//! memory, with the alignment and rebasing the format needs, and no compute.

const std = @import("std");

const compression = @import("ipc/compression.zig");
const format = @import("ipc/format.zig");
const reader = @import("ipc/reader.zig");
const writer = @import("ipc/writer.zig");

/// The body codecs an IPC stream may use.
pub const BodyCodec = format.BodyCodec;
pub const StreamWriter = writer.StreamWriter;
pub const FileWriter = writer.FileWriter;
pub const WriterOptions = writer.WriterOptions;
pub const StreamReader = reader.StreamReader;
pub const FileReader = reader.FileReader;
pub const ReaderOptions = reader.ReaderOptions;
pub const exportStream = reader.exportStream;
pub const exportFileStream = reader.exportFileStream;
pub const ReadError = reader.Error;
pub const WriteError = writer.WriteError;

test {
    std.testing.refAllDecls(writer);
    std.testing.refAllDecls(reader);
    std.testing.refAllDecls(compression);
    _ = @import("ipc/flatbuffer.zig");
    _ = @import("ipc/format.zig");
}
