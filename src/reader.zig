//! Opens a Parquet file held in memory or behind a `std.Io.File`.
//!
//! A `Reader` owns its parsed metadata and decode scratch. With `openBuffer`
//! it borrows the caller's bytes, which must stay unchanged until `deinit`.
//! With `openFile` it reads the footer into memory it owns and later reads
//! column chunks with positional reads; the caller keeps the file open until
//! `deinit`.

const std = @import("std");

const batch_mod = @import("batch.zig");
const decode = @import("decode.zig");
const metadata = @import("metadata.zig");

const Batch = batch_mod.Batch;

pub const MAGIC = "PAR1";
pub const MAGIC_ENCRYPTED = "PARE";

/// Footer, page, and optional per-column limits. These do not bound RSS.
pub const Options = struct {
    max_footer_bytes: u32 = 64 * 1024 * 1024,
    /// Applied to the declared uncompressed size of every page.
    max_page_bytes: u32 = 64 * 1024 * 1024,
    /// Maximum stored chunk bytes read or borrowed. Compatibility padding
    /// uses only the remaining budget. Unlimited by default.
    max_chunk_bytes: usize = std.math.maxInt(usize),
    /// Maximum live requested bytes in Batch and decode scratch buffers,
    /// including retained capacity and overlapping allocations during growth.
    /// Excludes metadata, chunk bytes, allocator overhead, and the input.
    /// An existing batch above this limit must be freed before reuse.
    max_decode_bytes: usize = std.math.maxInt(usize),
    verify_checksums: bool = true,
    limits: metadata.Limits = .{},
};

pub const OpenError = error{
    InvalidMagic,
    Truncated,
    FooterTooLarge,
    Encrypted,
} || metadata.Error;

pub const FileOpenError = OpenError || std.Io.File.ReadPositionalError || std.Io.File.LengthError;

pub const ReadOptions = struct {
    layout: batch_mod.Layout = .spaced,
};

pub const ReadError = decode.Error || std.Io.File.ReadPositionalError || error{
    RowGroupOutOfRange,
    ColumnOutOfRange,
    InvalidMetadata,
    Encrypted,
    ExternalColumnChunk,
};

/// Bytes read past a chunk's declared end. Some writers leave the dictionary
/// page header out of `total_compressed_size`; Arrow C++ pads by the same
/// amount for files from those writers.
const CHUNK_PADDING = 100;

pub const Reader = struct {
    gpa: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    source: Source,
    footer_len: u32,
    metadata: metadata.FileMetaData,
    options: Options,
    scratch: decode.Scratch = .{},
    chunk_buffer: std.ArrayList(u8) = .empty,

    pub fn deinit(reader: *Reader) void {
        reader.scratch.deinit(reader.gpa);
        reader.chunk_buffer.deinit(reader.gpa);
        reader.arena.deinit();
        reader.* = undefined;
    }

    /// Decodes leaf `column` of `row_group`. The caller owns the returned
    /// batch and frees it with `Batch.deinit(allocator)`.
    pub fn readColumn(
        reader: *Reader,
        allocator: std.mem.Allocator,
        row_group: usize,
        column: usize,
        options: ReadOptions,
    ) ReadError!Batch {
        var batch: Batch = .{};
        errdefer batch.deinit(allocator);
        try reader.readColumnInto(allocator, row_group, column, options, &batch);
        return batch;
    }

    /// Decodes leaf `column` of `row_group` into `batch`, reusing its
    /// buffers. `allocator` must be the allocator that owns `batch`. On
    /// failure the batch may contain partial data; it can be reused or freed.
    pub fn readColumnInto(
        reader: *Reader,
        allocator: std.mem.Allocator,
        row_group: usize,
        column: usize,
        options: ReadOptions,
        batch: *Batch,
    ) ReadError!void {
        const meta = &reader.metadata;
        if (row_group >= meta.row_groups.len) return error.RowGroupOutOfRange;
        if (column >= meta.columns.len) return error.ColumnOutOfRange;
        const chunk = meta.row_groups[row_group].columns[column];
        const leaf = meta.columns[column];
        if (chunk.encrypted) return error.Encrypted;
        if (!chunk.has_metadata or chunk.path_mismatch) return error.InvalidMetadata;
        if (chunk.file_path != null) return error.ExternalColumnChunk;
        if (chunk.physical_type != leaf.physical_type) return error.InvalidMetadata;
        if (chunk.num_values < 0 or chunk.total_compressed_size < 0 or chunk.data_page_offset < 0) {
            return error.InvalidMetadata;
        }
        const rows = meta.row_groups[row_group].num_rows;
        if (rows < 0 or (leaf.max_repetition_level == 0 and chunk.num_values != rows)) {
            return error.InvalidMetadata;
        }
        if (chunk.total_compressed_size > reader.options.max_chunk_bytes) return error.ChunkTooLarge;

        var start: u64 = @intCast(chunk.data_page_offset);
        if (chunk.dictionary_page_offset) |offset| {
            if (offset > 0 and offset < chunk.data_page_offset) start = @intCast(offset);
        }
        const data_end = reader.dataEnd();
        if (start > data_end) return error.InvalidMetadata;
        const declared = std.math.add(u64, start, @intCast(chunk.total_compressed_size)) catch return error.InvalidMetadata;
        if (declared > data_end) return error.InvalidMetadata;
        const end = @min(data_end, declared +| CHUNK_PADDING, start +| reader.options.max_chunk_bytes);
        const bytes = try reader.chunkBytes(start, end);

        try decode.decodeChunk(allocator, reader.gpa, &reader.scratch, .{
            .bytes = bytes,
            .column = leaf,
            .codec = chunk.codec,
            .num_values = @intCast(chunk.num_values),
            .declared_bytes = @intCast(declared - start),
        }, options.layout, .{
            .verify_checksums = reader.options.verify_checksums,
            .max_page_bytes = reader.options.max_page_bytes,
            .max_decode_bytes = reader.options.max_decode_bytes,
        }, batch);
        if (batch.rowCount() != rows) return error.InvalidMetadata;
    }

    /// Offset where the footer starts: column chunks must end at or before it.
    fn dataEnd(reader: *const Reader) u64 {
        return switch (reader.source) {
            .buffer => |bytes| bytes.len - 8 - reader.footer_len,
            .file => |file| file.size - 8 - reader.footer_len,
        };
    }

    fn chunkBytes(reader: *Reader, start: u64, end: u64) ReadError![]const u8 {
        switch (reader.source) {
            .buffer => |bytes| return bytes[@intCast(start)..@intCast(end)],
            .file => |file| {
                const len: usize = @intCast(end - start);
                if (reader.options.max_chunk_bytes == std.math.maxInt(usize)) {
                    try reader.chunk_buffer.resize(reader.gpa, len);
                } else {
                    try reader.chunk_buffer.ensureTotalCapacityPrecise(reader.gpa, len);
                    reader.chunk_buffer.items.len = len;
                }
                const n = try file.file.readPositionalAll(file.io, reader.chunk_buffer.items, start);
                if (n != len) return error.Truncated;
                return reader.chunk_buffer.items;
            },
        }
    }

    /// Finds a leaf column by dotted path, such as `"point.x"`.
    pub fn findColumn(reader: *const Reader, dotted_path: []const u8) ?usize {
        return metadata.findColumn(reader.metadata.columns, dotted_path);
    }
};

pub const Source = union(enum) {
    buffer: []const u8,
    file: struct { io: std.Io, file: std.Io.File, size: u64 },
};

/// Opens a file held in `bytes`. The reader borrows `bytes` until `deinit`.
pub fn openBuffer(gpa: std.mem.Allocator, bytes: []const u8, options: Options) OpenError!Reader {
    const footer_len = try checkTail(bytes.len, bytes[bytes.len -| 8..], options);
    if (!std.mem.eql(u8, bytes[0..4], MAGIC)) return error.InvalidMagic;
    const footer = bytes[bytes.len - 8 - footer_len ..][0..footer_len];

    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const meta = try metadata.parse(arena.allocator(), footer, options.limits);
    return .{
        .gpa = gpa,
        .arena = arena,
        .source = .{ .buffer = bytes },
        .footer_len = footer_len,
        .metadata = meta,
        .options = options,
    };
}

/// Opens `file`, reading only its footer. The caller keeps `file` open until
/// the reader's `deinit`.
pub fn openFile(gpa: std.mem.Allocator, io: std.Io, file: std.Io.File, options: Options) FileOpenError!Reader {
    const size = try file.length(io);
    var tail: [8]u8 = undefined;
    if (size < tail.len) return error.Truncated;
    try readExact(io, file, &tail, size - tail.len);
    const footer_len = try checkTail(size, &tail, options);
    var head: [4]u8 = undefined;
    try readExact(io, file, &head, 0);
    if (!std.mem.eql(u8, &head, MAGIC)) return error.InvalidMagic;

    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const footer = try arena.allocator().alloc(u8, footer_len);
    try readExact(io, file, footer, size - 8 - footer_len);
    const meta = try metadata.parse(arena.allocator(), footer, options.limits);
    return .{
        .gpa = gpa,
        .arena = arena,
        .source = .{ .file = .{ .io = io, .file = file, .size = size } },
        .footer_len = footer_len,
        .metadata = meta,
        .options = options,
    };
}

/// Validates the trailing magic and footer length of a file of `size` bytes
/// whose last bytes are `tail`, and returns the footer length.
fn checkTail(size: u64, tail: []const u8, options: Options) OpenError!u32 {
    // Leading magic, footer length, and trailing magic.
    if (size < 12 or tail.len < 8) {
        if (tail.len >= 4 and std.mem.eql(u8, tail[tail.len - 4 ..], MAGIC_ENCRYPTED)) return error.Encrypted;
        return error.Truncated;
    }
    const magic = tail[tail.len - 4 ..];
    if (std.mem.eql(u8, magic, MAGIC_ENCRYPTED)) return error.Encrypted;
    if (!std.mem.eql(u8, magic, MAGIC)) return error.InvalidMagic;
    const footer_len = std.mem.readInt(u32, tail[tail.len - 8 ..][0..4], .little);
    if (footer_len > options.max_footer_bytes) return error.FooterTooLarge;
    if (footer_len > size - 12) return error.Truncated;
    return footer_len;
}

fn readExact(io: std.Io, file: std.Io.File, buffer: []u8, offset: u64) (std.Io.File.ReadPositionalError || error{Truncated})!void {
    const n = try file.readPositionalAll(io, buffer, offset);
    if (n != buffer.len) return error.Truncated;
}
