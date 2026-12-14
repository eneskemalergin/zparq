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
const page_reader = @import("page_reader.zig");

const ColumnChunk = batch_mod.ColumnChunk;

pub const file_magic = "PAR1";
pub const encrypted_magic = "PARE";

/// The whole-column decode budget when `ReaderOptions.max_decode_bytes` is null.
pub const default_column_decode_bytes: usize = 1024 * 1024 * 1024;

/// Footer, page, and optional per-column limits. These do not bound RSS.
pub const ReaderOptions = struct {
    max_footer_bytes: u32 = 64 * 1024 * 1024,
    /// Bytes of one ColumnIndex or OffsetIndex, read by filtered and seeked
    /// streams. Its parsed form is charged to the same bound.
    max_index_bytes: usize = 64 * 1024 * 1024,
    /// Applied to the declared uncompressed size of every page.
    max_uncompressed_page_bytes: u32 = 64 * 1024 * 1024,
    /// Bytes a page header may take in a whole-column read. Cursors and streams
    /// take their own `max_header_bytes`. A header holds its page's smallest and
    /// largest value, which some writers store whole however long the text is.
    max_header_bytes: usize = 16 * 1024 * 1024,
    /// Maximum stored chunk bytes read or borrowed. Compatibility padding
    /// uses only the remaining budget. Unlimited by default.
    max_chunk_bytes: usize = std.math.maxInt(usize),
    /// Maximum live requested bytes in ColumnChunk and decode scratch buffers,
    /// including retained capacity and overlapping allocations during growth.
    /// Excludes metadata, chunk bytes, allocator overhead, and the input. A
    /// read from a file also holds one stored page outside it, bounded by
    /// `max_uncompressed_page_bytes`.
    /// An existing chunk above this limit must be freed before reuse. Null
    /// selects `default_column_decode_bytes`, which bounds the reservation a chunk's
    /// footer count asks for before any page is read.
    max_decode_bytes: ?usize = null,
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

pub const ReadColumnOptions = struct {
    layout: batch_mod.Layout = .spaced,
};

pub const ReadError = decode.Error || std.Io.File.ReadPositionalError || error{
    RowGroupOutOfRange,
    ColumnOutOfRange,
    InvalidMetadata,
    Encrypted,
    ExternalColumnChunk,
    IndexTooLarge,
    HeaderTooLarge,
};

/// Bytes a legacy file's chunk may read past its declared end. parquet-mr
/// before 1.2.9 left the dictionary page header out of `total_compressed_size`
/// (PARQUET-816), so the last page of such a chunk can end this far past it.
const legacy_chunk_padding = 100;

/// Where a column chunk lies in the file, validated against its metadata.
pub const ChunkSpan = struct {
    chunk: metadata.ColumnMetaData,
    /// The chunk's first page: its dictionary page when it has one.
    start: u64,
    /// The chunk's declared end. A page must start before it.
    declared: u64,
    /// The last byte the chunk may read: `declared`, or `declared` plus the
    /// legacy padding for a file that needs it.
    end: u64,
};

/// Whether a file written by `created_by` may end a page past its chunk's
/// declared end. Only parquet-mr before 1.2.9 does, and a parquet-mr file
/// that names no version is treated as one of them. Other writers' pages end
/// inside their chunks, so a page that ends past the declared end is damaged.
pub fn needsLegacyPadding(created_by: ?[]const u8) bool {
    const text = created_by orelse return false;
    if (!std.mem.startsWith(u8, text, "parquet-mr")) return false;
    const marker = "version ";
    const at = std.mem.indexOf(u8, text, marker) orelse return true;
    var rest = text[at + marker.len ..];
    var version = [3]u32{ 0, 0, 0 };
    for (&version) |*part| {
        var len: usize = 0;
        while (len < rest.len and std.ascii.isDigit(rest[len])) len += 1;
        part.* = std.fmt.parseInt(u32, rest[0..len], 10) catch |err| switch (err) {
            // A component past u32 is above every legacy release.
            error.Overflow => return false,
            error.InvalidCharacter => 0,
        };
        rest = rest[len..];
        if (rest.len == 0 or rest[0] != '.') break;
        rest = rest[1..];
    }
    return std.mem.order(u32, &version, &.{ 1, 2, 9 }) == .lt;
}

pub const Reader = struct {
    gpa: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    source: Source,
    footer_len: u32,
    metadata: metadata.FileMetaData,
    options: ReaderOptions,
    scratch: decode.Scratch = .{},

    pub fn deinit(reader: *Reader) void {
        reader.scratch.deinit(reader.gpa);
        reader.arena.deinit();
        reader.* = undefined;
    }

    /// Decodes leaf `column` of `row_group`. The caller owns the returned
    /// batch and frees it with `ColumnChunk.deinit(allocator)`.
    pub fn readColumn(
        reader: *Reader,
        allocator: std.mem.Allocator,
        row_group: usize,
        column: usize,
        options: ReadColumnOptions,
    ) ReadError!ColumnChunk {
        var batch: ColumnChunk = .{};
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
        options: ReadColumnOptions,
        batch: *ColumnChunk,
    ) ReadError!void {
        try page_reader.readWhole(reader, allocator, row_group, column, options.layout, batch);
        const rows = reader.metadata.row_groups[row_group].num_rows;
        if (batch.rowCount() != rows) return error.InvalidMetadata;
    }

    /// Validates the chunk of leaf `column` in `row_group` against the footer,
    /// and returns where its bytes lie. Every reader of a chunk takes its span here.
    pub fn chunkSpan(reader: *const Reader, row_group: usize, column: usize) ReadError!ChunkSpan {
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
            // A chunk without values may leave its data page offset at 0 and hold only its dictionary.
            const unset_data = chunk.num_values == 0 and chunk.data_page_offset == 0;
            if (offset > 0 and (offset < chunk.data_page_offset or unset_data)) start = @intCast(offset);
        }
        const data_end = reader.dataEnd();
        if (start > data_end) return error.InvalidMetadata;
        const declared = std.math.add(u64, start, @intCast(chunk.total_compressed_size)) catch return error.InvalidMetadata;
        if (declared > data_end) return error.InvalidMetadata;
        const padding: u64 = if (needsLegacyPadding(meta.created_by)) legacy_chunk_padding else 0;
        const end = @min(data_end, declared +| padding, start +| reader.options.max_chunk_bytes);
        return .{ .chunk = chunk, .start = start, .declared = declared, .end = end };
    }

    /// Offset where the footer starts: column chunks must end at or before it.
    fn dataEnd(reader: *const Reader) u64 {
        return switch (reader.source) {
            .buffer => |bytes| bytes.len - 8 - reader.footer_len,
            .file => |file| file.size - 8 - reader.footer_len,
        };
    }

    /// Returns the bytes of a ColumnIndex or OffsetIndex, which must lie before
    /// the footer and within `max_index_bytes`. A file source reads them into
    /// `buffer`; the caller parses them before the next call that reuses it.
    pub fn indexBytes(reader: *const Reader, buffer: *std.ArrayList(u8), location: metadata.IndexLocation) ReadError![]const u8 {
        if (location.offset < 0 or location.length < 0) return error.InvalidMetadata;
        const start: u64 = @intCast(location.offset);
        const end = std.math.add(u64, start, @intCast(location.length)) catch return error.InvalidMetadata;
        if (end > reader.dataEnd()) return error.InvalidMetadata;
        if (end - start > reader.options.max_index_bytes) return error.IndexTooLarge;
        switch (reader.source) {
            .buffer => |bytes| return bytes[@intCast(start)..@intCast(end)],
            .file => |file| {
                const len: usize = @intCast(end - start);
                try buffer.resize(reader.gpa, len);
                try file.read(buffer.items, start);
                return buffer.items;
            },
        }
    }

    /// The index of the leaf column at a dotted path, such as `"point.x"`, or null.
    pub fn findColumn(reader: *const Reader, dotted_path: []const u8) ?usize {
        return metadata.findColumn(reader.metadata.columns, dotted_path);
    }

    /// The index of the first top-level field named exactly `name`, as
    /// `RecordBatchReaderOptions.fields` and the filter terms take it, or null.
    /// A nested name such as `"point.x"` is not a top-level field.
    pub fn fieldIndex(reader: *const Reader, name: []const u8) ?usize {
        const schema = reader.metadata.schema;
        if (schema.len == 0) return null;
        // The schema lists its nodes in pre-order, so each top-level field is
        // followed by its subtree: count the nodes still owed to skip past it.
        var at: usize = 1;
        for (0..schema[0].num_children) |field| {
            if (at >= schema.len) return null;
            if (std.mem.eql(u8, schema[at].name, name)) return field;
            var owed: usize = 1;
            while (owed > 0) : (at += 1) {
                if (at >= schema.len) return null;
                owed = owed - 1 + schema[at].num_children;
            }
        }
        return null;
    }
};

pub const Source = union(enum) {
    buffer: []const u8,
    file: FileSource,
};

/// A Parquet file of `size` bytes that starts at `start` in `file`. Offsets are the Parquet
/// file's own.
pub const FileSource = struct {
    io: std.Io,
    file: std.Io.File,
    start: u64,
    size: u64,

    /// Fills `buffer` with the bytes from `offset` on.
    pub fn read(source: FileSource, buffer: []u8, offset: u64) (std.Io.File.ReadPositionalError || error{Truncated})!void {
        if (try source.file.readPositionalAll(source.io, buffer, source.start + offset) != buffer.len) return error.Truncated;
    }
};

/// Opens a file held in `bytes`. The reader borrows `bytes` until `deinit`.
pub fn openBuffer(gpa: std.mem.Allocator, bytes: []const u8, options: ReaderOptions) OpenError!Reader {
    const footer_len = try checkTail(bytes.len, bytes[bytes.len -| 8..], options);
    if (!std.mem.eql(u8, bytes[0..4], file_magic)) return error.InvalidMagic;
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
pub fn openFile(gpa: std.mem.Allocator, io: std.Io, file: std.Io.File, options: ReaderOptions) FileOpenError!Reader {
    return openFileRegion(gpa, io, file, 0, try file.length(io), options);
}

/// Opens the Parquet file that lies in `file` from `offset` on, `size` bytes long, such as a
/// member that a ZIP archive stores uncompressed. The caller keeps `file` open until the
/// reader's `deinit`. A region that ends past the end of `file` fails with `Truncated`.
pub fn openFileRegion(gpa: std.mem.Allocator, io: std.Io, file: std.Io.File, offset: u64, size: u64, options: ReaderOptions) FileOpenError!Reader {
    const source: FileSource = .{ .io = io, .file = file, .start = offset, .size = size };
    // Every offset inside the region is below `size`, so no later sum overflows either.
    _ = std.math.add(u64, offset, size) catch return error.Truncated;
    var tail: [8]u8 = undefined;
    if (size < tail.len) return error.Truncated;
    try source.read(&tail, size - tail.len);
    const footer_len = try checkTail(size, &tail, options);
    var head: [4]u8 = undefined;
    try source.read(&head, 0);
    if (!std.mem.eql(u8, &head, file_magic)) return error.InvalidMagic;

    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const footer = try arena.allocator().alloc(u8, footer_len);
    try source.read(footer, size - 8 - footer_len);
    const meta = try metadata.parse(arena.allocator(), footer, options.limits);
    return .{
        .gpa = gpa,
        .arena = arena,
        .source = .{ .file = source },
        .footer_len = footer_len,
        .metadata = meta,
        .options = options,
    };
}

/// Validates the trailing magic and footer length of a file of `size` bytes
/// whose last bytes are `tail`, and returns the footer length.
fn checkTail(size: u64, tail: []const u8, options: ReaderOptions) OpenError!u32 {
    // Leading magic, footer length, and trailing magic.
    if (size < 12 or tail.len < 8) {
        if (tail.len >= 4 and std.mem.eql(u8, tail[tail.len - 4 ..], encrypted_magic)) return error.Encrypted;
        return error.Truncated;
    }
    const magic = tail[tail.len - 4 ..];
    if (std.mem.eql(u8, magic, encrypted_magic)) return error.Encrypted;
    if (!std.mem.eql(u8, magic, file_magic)) return error.InvalidMagic;
    const footer_len = std.mem.readInt(u32, tail[tail.len - 8 ..][0..4], .little);
    if (footer_len > options.max_footer_bytes) return error.FooterTooLarge;
    if (footer_len > size - 12) return error.Truncated;
    return footer_len;
}

test "[edge] - [reader]: a parquet-mr version too large to parse takes no legacy padding" {
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 4294967296.0.0"));
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 1.2.4294967296"));
}

test "[unit] - [reader]: legacy chunk padding applies to parquet-mr before 1.2.9" {
    try std.testing.expect(!needsLegacyPadding(null));
    try std.testing.expect(!needsLegacyPadding("parquet-cpp-arrow version 25.0.1"));
    try std.testing.expect(needsLegacyPadding("parquet-mr"));
    try std.testing.expect(needsLegacyPadding("parquet-mr version 1.2.8 (build 0fda28af)"));
    try std.testing.expect(needsLegacyPadding("parquet-mr version 1.2.8-SNAPSHOT"));
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 1.2.9 (build 0fda28af)"));
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 1.10.0 (build 0fda28af)"));
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 2.0.0"));
}
