//! Walks the pages of one leaf column chunk and decodes them into a reusable
//! batch, a window of entries at a time. Cursors and record readers share
//! this path.
//!
//! A `PageReader` borrows its Reader and input until deinit. `fill` appends
//! the next entries of the chunk to its batch, reading the next page when the
//! current one is spent; `readWindow` empties the batch first. The decoded
//! entries of a leaf therefore follow its callers' windows, not the page
//! size. Stored-page and header buffers are reused across pages and rewinds.
//! Limits are passed per call, so a caller that owns several readers can
//! share one decode budget.

const std = @import("std");

const batch_mod = @import("batch.zig");
const decode = @import("decode.zig");
const metadata = @import("metadata.zig");
const page = @import("page.zig");
const reader_mod = @import("reader.zig");

/// Per-leaf limits applied to each page read. Excludes the Reader's own limits,
/// which always apply as well.
pub const Limits = struct {
    max_stored_page_bytes: usize,
    max_header_bytes: usize,
    /// Decode budget for this call, including the leaf's retained decode buffers.
    max_decode_bytes: usize,
};

pub const Error = reader_mod.ReadError || error{HeaderTooLarge};

pub const PageReader = struct {
    reader: *const reader_mod.Reader,
    /// Owns the batch's buffers. Stream readers set it to their own allocator,
    /// because exported arrays adopt those buffers.
    allocator: std.mem.Allocator,
    column: metadata.Column,
    compression: metadata.Codec,
    pos: u64,
    start: u64,
    /// The chunk's declared end. `end` is later by the padding, so a page
    /// must start before `declared`.
    declared: u64,
    end: u64,
    /// Entries of the chunk in pages not started yet.
    remaining: u64,
    total: u64,
    scratch: decode.Scratch = .{},
    cursor: decode.Cursor = .{},
    batch: batch_mod.Batch = .{},
    stored: std.ArrayList(u8) = .empty,
    header_bytes: std.ArrayList(u8) = .empty,
    seen_dictionary: bool = false,
    seen_data: bool = false,
    /// Decode the leaf's values into the window in dictionary form (see `Batch.dictionary`).
    dictionary: bool = false,

    /// A reader with no chunk: `fill` is never called on it, and `deinit`
    /// frees only buffers it owns. Holds no file state.
    pub fn detached(reader: *const reader_mod.Reader, column_index: usize) PageReader {
        return .{
            .reader = reader,
            .allocator = reader.gpa,
            .column = reader.metadata.columns[column_index],
            .compression = .uncompressed,
            .pos = 0,
            .start = 0,
            .declared = 0,
            .end = 0,
            .remaining = 0,
            .total = 0,
        };
    }

    /// Validates the chunk of leaf `column_index` in `row_group`. The reader
    /// must outlive the returned value.
    pub fn init(reader: *const reader_mod.Reader, row_group: usize, column_index: usize) reader_mod.ReadError!PageReader {
        if (row_group >= reader.metadata.row_groups.len) return error.RowGroupOutOfRange;
        if (column_index >= reader.metadata.columns.len) return error.ColumnOutOfRange;
        const group = reader.metadata.row_groups[row_group];
        const column = reader.metadata.columns[column_index];
        const chunk = group.columns[column_index];
        if (chunk.encrypted) return error.Encrypted;
        if (!chunk.has_metadata or chunk.path_mismatch or chunk.physical_type != column.physical_type) return error.InvalidMetadata;
        if (chunk.file_path != null) return error.ExternalColumnChunk;
        if (group.num_rows < 0 or chunk.num_values < 0 or (column.max_repetition_level == 0 and chunk.num_values != group.num_rows) or chunk.total_compressed_size < 0 or chunk.data_page_offset < 0) return error.InvalidMetadata;
        if (chunk.total_compressed_size > reader.options.max_chunk_bytes) return error.ChunkTooLarge;
        var start: u64 = @intCast(chunk.data_page_offset);
        if (chunk.dictionary_page_offset) |dictionary| {
            if (dictionary > 0 and dictionary < chunk.data_page_offset) start = @intCast(dictionary);
        }
        const size: u64 = switch (reader.source) {
            .buffer => |bytes| bytes.len,
            .file => |file| file.size,
        };
        const data_end = size - 8 - reader.footer_len;
        const declared = std.math.add(u64, start, @intCast(chunk.total_compressed_size)) catch return error.InvalidMetadata;
        if (start > data_end or declared > data_end) return error.InvalidMetadata;
        return .{
            .reader = reader,
            .allocator = reader.gpa,
            .column = column,
            .compression = chunk.codec,
            .pos = start,
            .start = start,
            .declared = declared,
            .end = @min(data_end, declared +| 100, start +| reader.options.max_chunk_bytes),
            .remaining = @intCast(chunk.num_values),
            .total = @intCast(chunk.num_values),
        };
    }

    pub fn deinit(pages: *PageReader) void {
        const allocator = pages.reader.gpa;
        pages.scratch.deinit(allocator);
        pages.batch.deinit(pages.allocator);
        pages.stored.deinit(allocator);
        pages.header_bytes.deinit(allocator);
        pages.* = undefined;
    }

    /// Restarts the chunk at its first page, keeping every buffer. Entries in
    /// the current batch are discarded.
    pub fn rewind(pages: *PageReader) void {
        pages.pos = pages.start;
        pages.remaining = pages.total;
        pages.batch.clear();
        pages.cursor = .{};
        pages.scratch.dict_count = 0;
        pages.seen_data = false;
        pages.seen_dictionary = false;
    }

    /// Entries of the chunk not decoded yet: the rest of the current page and
    /// every page after it.
    pub fn pending(pages: *const PageReader) u64 {
        return pages.remaining + pages.cursor.left;
    }

    /// Empties the batch and fills it with the next window of at most
    /// `max_entries` entries. The caller must have finished with the previous
    /// batch. Check `pending` first: an exhausted chunk leaves the batch empty.
    pub fn readWindow(pages: *PageReader, limits: Limits, max_entries: usize) Error!void {
        pages.batch.clear();
        _ = try pages.fill(limits, max_entries);
    }

    /// Appends up to `max_entries` entries of the chunk to the batch and
    /// returns how many. Returns 0 only when the chunk has no entries left.
    /// Entries already in the batch keep their positions.
    pub fn fill(pages: *PageReader, limits: Limits, max_entries: usize) Error!usize {
        decode.setColumn(&pages.batch, pages.column, .spaced);
        pages.batch.dictionary = pages.dictionary;
        while (pages.cursor.left == 0) {
            if (pages.remaining == 0) return 0;
            try pages.readPage(limits);
        }
        const n = @min(max_entries, pages.cursor.left);
        try decode.decodeEntries(pages.context(limits), &pages.batch, &pages.cursor, n, false);
        if (pages.cursor.left == 0) try decode.finishDataPage(&pages.cursor);
        return n;
    }

    fn context(pages: *PageReader, limits: Limits) decode.Context {
        const options = pages.reader.options;
        return .{
            .allocator = pages.allocator,
            .scratch_allocator = pages.reader.gpa,
            .scratch = &pages.scratch,
            .column = pages.column,
            .compression = pages.compression,
            .options = .{
                .verify_checksums = options.verify_checksums,
                .max_page_bytes = options.max_page_bytes,
                .max_decode_bytes = @min(options.max_decode_bytes, limits.max_decode_bytes),
            },
        };
    }

    /// Reads the next page of the chunk. A dictionary is decoded into the
    /// scratch; a data page starts the cursor, and its entries are decoded by `fill`.
    fn readPage(pages: *PageReader, limits: Limits) Error!void {
        const allocator = pages.reader.gpa;
        if (pages.pos == pages.end or pages.pos >= pages.declared) return error.Truncated;
        const limit: usize = @intCast(@min(pages.end - pages.pos, limits.max_header_bytes));
        var size: usize = @min(limit, 128);
        const parsed = while (true) {
            try pages.header_bytes.ensureTotalCapacityPrecise(allocator, size);
            pages.header_bytes.items.len = size;
            try pages.readAt(pages.header_bytes.items, pages.pos);
            const result = page.parseHeader(pages.header_bytes.items) catch |err| {
                if (err != error.InvalidThrift or size == limit) return if (size == limits.max_header_bytes) error.HeaderTooLarge else err;
                size = @min(limit, size *| 2);
                continue;
            };
            break result;
        };
        const header = parsed.header;
        if (header.compressed_size > limits.max_stored_page_bytes or header.uncompressed_size > pages.reader.options.max_page_bytes) return error.PageTooLarge;
        pages.pos += parsed.len;
        if (header.compressed_size > pages.end - pages.pos) return error.Truncated;
        const payload: []const u8 = switch (pages.reader.source) {
            .buffer => |bytes| bytes[@intCast(pages.pos)..][0..header.compressed_size],
            .file => blk: {
                try pages.stored.ensureTotalCapacityPrecise(allocator, header.compressed_size);
                pages.stored.items.len = header.compressed_size;
                try pages.readAt(pages.stored.items, pages.pos);
                break :blk pages.stored.items;
            },
        };
        pages.pos += payload.len;
        const count: u64 = switch (header.page_type) {
            .data_page => header.data.?.num_values,
            .data_page_v2 => header.data_v2.?.num_values,
            else => 0,
        };
        if (count > pages.remaining) return error.InvalidMetadata;
        const options = pages.context(limits).options;
        switch (header.page_type) {
            .dictionary_page => {
                if (pages.seen_dictionary or pages.seen_data) return error.CorruptPage;
                pages.seen_dictionary = true;
                try decode.checkPage(options, header, payload);
                try decode.decodeDictionary(pages.context(limits), &pages.batch, header, payload);
            },
            .data_page, .data_page_v2 => {
                pages.seen_data = true;
                const current: page.Page = .{ .header = header, .payload = payload, .offset = 0 };
                try decode.checkPage(options, header, payload);
                _ = try decode.startDataPage(pages.context(limits), &pages.batch, &pages.cursor, current);
                pages.remaining -= count;
                if (count == 0) try decode.finishDataPage(&pages.cursor);
            },
            .index_page => {},
            _ => return error.UnsupportedPage,
        }
    }

    fn readAt(pages: *PageReader, destination: []u8, offset: u64) reader_mod.ReadError!void {
        switch (pages.reader.source) {
            .buffer => |bytes| @memcpy(destination, bytes[@intCast(offset)..][0..destination.len]),
            .file => |file| if (try file.file.readPositionalAll(file.io, destination, offset) != destination.len) return error.Truncated,
        }
    }
};
