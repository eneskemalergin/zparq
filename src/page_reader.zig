//! Walks the pages of one leaf column chunk and decodes them into a batch.
//! Whole-column reads, cursors, and record readers all share this path, so a
//! page is checked the same way whichever caller reads it.
//!
//! A `PageReader` borrows its Reader and input until deinit. `fill` appends
//! the next entries of the chunk to its batch, reading the next page when the
//! current one is spent; `readWindow` empties the batch first. The decoded
//! entries of a leaf therefore follow its callers' windows, not the page
//! size. Stored-page and header buffers are reused across pages and rewinds. A
//! large Snappy page is decompressed as its values are read (`snappy_window.zig`),
//! and one whose values do not lie in reading order is read from a file in pieces
//! while it is decompressed.
//! Limits are passed per call, so a caller that owns several readers can
//! share one decode budget. `readWhole` runs the same loop over a whole chunk
//! into a caller's batch.
//!
//! `seek` starts a chunk with an OffsetIndex at a row and stops it before a
//! later row, so a filtered stream reads only the pages of the rows it selects.

const std = @import("std");

const batch_mod = @import("batch.zig");
const codec = @import("codec.zig");
const crc32 = @import("crc32.zig");
const decode = @import("decode.zig");
const metadata = @import("metadata.zig");
const page = @import("page.zig");
const reader_mod = @import("reader.zig");
const snappy_window = @import("snappy_window.zig");

/// Per-leaf limits applied to each page read. Excludes the Reader's own limits,
/// which always apply as well.
pub const Limits = struct {
    max_stored_page_bytes: usize,
    max_header_bytes: usize,
    /// Decode budget for this call, including the leaf's retained decode buffers.
    max_decode_bytes: usize,
    /// Buffer shared by the leaves of a stream that decode in turn. A stored
    /// page that nothing refers to after its call is read into it; see `payloadBuffer`.
    payloads: ?*std.ArrayList(u8) = null,
    /// Bytes read past a page header, shared by the leaves of a stream; see `ReadAhead`.
    ahead: ?*ReadAhead = null,
};

/// The last bytes read from a file source past what a read asked for. A small page
/// follows its header at once, and a dictionary page and the first data page of a small
/// chunk follow each other, so one read of the file serves them all. The bytes are kept
/// by their place in the file, so the leaves of a stream share one buffer.
pub const ReadAhead = struct {
    bytes: std.ArrayList(u8) = .empty,
    start: u64 = 0,

    const size = 16 * 1024;

    pub fn deinit(ahead: *ReadAhead, allocator: std.mem.Allocator) void {
        ahead.bytes.deinit(allocator);
        ahead.* = undefined;
    }

    /// The bytes held from `offset` on.
    fn at(ahead: *const ReadAhead, offset: u64) []const u8 {
        if (offset < ahead.start or offset - ahead.start >= ahead.bytes.items.len) return &.{};
        return ahead.bytes.items[@intCast(offset - ahead.start)..];
    }
};

pub const Error = reader_mod.ReadError;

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
    /// Where a read past what is asked for must stop: the chunk's end, or the end of the
    /// page being read when only some pages of the chunk are.
    ahead_end: u64,
    /// Entries of the chunk in pages not started yet.
    remaining: u64,
    total: u64,
    scratch: decode.Scratch = .{},
    cursor: decode.Cursor = .{},
    batch: batch_mod.ColumnChunk = .{},
    stored: std.ArrayList(u8) = .empty,
    header_bytes: std.ArrayList(u8) = .empty,
    /// Where the stored bytes of the page begin that `cursor` reads through a window.
    stored_at: u64 = 0,
    seen_dictionary: bool = false,
    seen_data: bool = false,
    /// The chunk whose dictionary `scratch` holds, by where it and its data pages start, and
    /// the entries of that dictionary. A seek within the chunk does not read it again. Null
    /// for a window in dictionary form, whose dictionary is numbered as the pages use it.
    held_dictionary: ?struct { start: u64, data: u64, count: usize } = null,
    /// Whether the bytes after the chunk's last value were checked (see `checkTail`).
    tail_checked: bool = false,
    /// Decode the leaf's values into the window in dictionary form (see `ColumnChunk.dictionary`).
    dictionary: bool = false,
    /// Data page locations from the OffsetIndex, owned by the caller. Empty
    /// reads the chunk in order from its start. Set by `seek`, which then
    /// reads only the pages from `next_page` up to `stop_page`.
    locations: []const metadata.PageLocation = &.{},
    next_page: usize = 0,
    stop_page: usize = 0,
    /// Rows of the row group that the locations describe.
    rows: u64 = 0,
    /// Layout of the batch: `spaced` gives a slot per row or list element, and
    /// `dense` gives one per present value.
    layout: batch_mod.Layout = .spaced,
    /// Definition level of the last entry decoded from a repeated leaf's chunk, or
    /// null before the first. The next entry's levels are checked against it.
    last_definition: ?u16 = null,
    /// Lets a window of PLAIN fixed-width values borrow them from the page body
    /// (`decode.Options.borrow_values`). Only a reader whose batch is emptied by
    /// `readWindow` before each page may set it, since `fill` appends.
    borrow_values: bool = false,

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
            .ahead_end = 0,
            .remaining = 0,
            .total = 0,
        };
    }

    /// Validates the chunk of leaf `column_index` in `row_group`. A row group
    /// without rows must have chunks without values, which this checks. The
    /// reader must outlive the returned value.
    pub fn init(reader: *const reader_mod.Reader, row_group: usize, column_index: usize) reader_mod.ReadError!PageReader {
        const span = try reader.chunkSpan(row_group, column_index);
        var pages: PageReader = .{
            .reader = reader,
            .allocator = reader.gpa,
            .column = reader.metadata.columns[column_index],
            .compression = span.chunk.codec,
            .pos = span.start,
            .start = span.start,
            .declared = span.declared,
            .end = span.end,
            .ahead_end = span.end,
            .remaining = @intCast(span.chunk.num_values),
            .total = @intCast(span.chunk.num_values),
        };
        errdefer pages.deinit();
        if (reader.metadata.row_groups[row_group].num_rows == 0) try pages.checkNoValues();
        return pages;
    }

    /// Checks that the chunk of a row group without rows holds no values: every
    /// data page in it is empty. Pages are read by header only.
    fn checkNoValues(pages: *PageReader) reader_mod.ReadError!void {
        if (pages.total != 0) return error.InvalidMetadata;
        const limits: Limits = .{ .max_stored_page_bytes = 0, .max_header_bytes = pages.reader.options.max_header_bytes, .max_decode_bytes = 0 };
        while (pages.pos < pages.declared) {
            const header = pages.readHeader(limits) catch |err| return switch (err) {
                error.HeaderTooLarge => error.CorruptPage,
                else => |other| other,
            };
            if (header.compressed_size > pages.end - pages.pos) return error.Truncated;
            if (header.valueCount() != 0) return error.InvalidMetadata;
            pages.pos += header.compressed_size;
        }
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
        pages.ahead_end = pages.end;
        pages.remaining = pages.total;
        pages.batch.clear();
        pages.cursor = .{};
        pages.scratch.dict_count = 0;
        pages.seen_data = false;
        pages.tail_checked = false;
        pages.seen_dictionary = false;
        pages.last_definition = null;
        pages.locations = &.{};
        pages.next_page = 0;
        pages.stop_page = 0;
    }

    /// Starts the chunk at row `row` of a row group of `rows` rows, and stops
    /// before the first page that begins at or after `end`. The pages between
    /// are read through `locations`, the chunk's data page locations; pages
    /// outside them are never read. The pages before the first location, a
    /// dictionary page and index pages, are read first; a data page among them,
    /// or a page that runs past the first location, is corrupt. Returns the rows
    /// of the page holding `row` that come before `row`; the caller drops them.
    /// The reader must be fresh (see `rewind`), and `locations` must outlive its
    /// reads.
    pub fn seek(pages: *PageReader, limits: Limits, locations: []const metadata.PageLocation, rows: u64, row: u64, end: u64) Error!u64 {
        if (locations.len == 0 or row >= end or end > rows) return error.InvalidMetadata;
        pages.rewind();
        const first_offset: u64 = @intCast(locations[0].offset);
        const held = pages.held_dictionary;
        if (held != null and held.?.start == pages.start and held.?.data == first_offset) {
            pages.scratch.dict_count = held.?.count;
            pages.seen_dictionary = true;
        } else if (pages.start < first_offset) {
            // The locations are not installed yet, so these read the pages at the chunk start in order.
            decode.setColumn(&pages.batch, pages.column, pages.layout);
            pages.batch.dictionary = pages.dictionary;
            pages.pos = pages.start;
            pages.ahead_end = @min(pages.end, first_offset);
            while (pages.pos < first_offset) {
                try pages.readPage(limits);
                if (pages.seen_data) return error.CorruptPage;
            }
            if (pages.pos != first_offset) return error.CorruptPage;
            if (pages.seen_dictionary and !pages.dictionary) pages.held_dictionary = .{ .start = pages.start, .data = first_offset, .count = pages.scratch.dict_count };
        }
        pages.locations = locations;
        pages.rows = rows;
        // The page holding `row` is the last one that starts at or before it.
        const first = countBelow(locations, row + 1) - 1;
        const stop = countBelow(locations, end);
        const first_row: u64 = @intCast(locations[first].first_row);
        pages.next_page = first;
        pages.stop_page = stop;
        // A flat leaf has one entry per row, so the rows left are exact. A repeated
        // leaf's entries are counted by its pages, and the total bounds them.
        if (pages.column.max_repetition_level == 0) pages.remaining = pages.total - first_row;
        return row - first_row;
    }

    /// Whether row `row`, which is not before the rows read last, is in the window, in the
    /// page being decoded, or in a chunk without locations, which is read in order.
    pub fn reaches(pages: *const PageReader, row: u64) bool {
        if (pages.locations.len == 0 or pages.next_page == pages.locations.len) return true;
        return row < @as(u64, @intCast(pages.locations[pages.next_page].first_row));
    }

    /// Goes on with the page that holds row `row`, which `reaches` finds in none read so far,
    /// and returns the first row of that page.
    pub fn skipTo(pages: *PageReader, row: u64) u64 {
        pages.next_page = countBelow(pages.locations, row + 1) - 1;
        const first_row: u64 = @intCast(pages.locations[pages.next_page].first_row);
        pages.cursor = .{};
        pages.last_definition = null;
        if (pages.column.max_repetition_level == 0) pages.remaining = pages.total - first_row;
        return first_row;
    }

    /// Moves the end of a seeked chunk's rows to `end`, which is not before the rows read last.
    pub fn extend(pages: *PageReader, end: u64) void {
        if (pages.locations.len > 0) pages.stop_page = countBelow(pages.locations, end);
    }

    /// Number of pages whose first row is below `limit`. The locations are sorted by row.
    fn countBelow(locations: []const metadata.PageLocation, limit: u64) usize {
        var lo: usize = 0;
        var hi: usize = locations.len;
        while (lo < hi) {
            const middle = lo + (hi - lo) / 2;
            if (@as(u64, @intCast(locations[middle].first_row)) < limit) lo = middle + 1 else hi = middle;
        }
        return lo;
    }

    /// Whether a data page is left to read: an indexed chunk has pages up to
    /// its stop page, and an unindexed one has entries left.
    fn pagesLeft(pages: *const PageReader) bool {
        if (pages.locations.len > 0) return pages.next_page < pages.stop_page;
        return pages.remaining > 0;
    }

    /// Entries of the chunk not decoded yet: the rest of the current page and
    /// every page after it. Only its zero-ness is exact for a seeked chunk.
    pub fn pending(pages: *const PageReader) u64 {
        return pages.cursor.left + if (pages.pagesLeft()) @max(pages.remaining, 1) else 0;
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
        decode.setColumn(&pages.batch, pages.column, pages.layout);
        pages.batch.dictionary = pages.dictionary;
        while (pages.cursor.left == 0) {
            if (!pages.pagesLeft()) return 0;
            if (pages.locations.len > 0) {
                const location = pages.locations[pages.next_page];
                pages.pos = @intCast(location.offset);
                pages.ahead_end = @min(pages.end, pages.pos +| (std.math.cast(u64, location.compressed_size) orelse 0));
                pages.next_page += 1;
            }
            try pages.readPage(limits);
        }
        var ctx = pages.context(limits);
        var stored: StoredReader = .{ .pages = pages, .buffer = limits.payloads orelse &pages.stored };
        const windowed = pages.cursor.window != null;
        if (windowed) ctx.stored = stored.source();
        const most: usize = if (windowed) decode.window_step else std.math.maxInt(usize);
        const n = @min(max_entries, pages.cursor.left, most);
        decode.decodeEntries(ctx, &pages.batch, &pages.cursor, n, pages.last_definition) catch |err| return stored.failure orelse err;
        if (pages.column.max_repetition_level != 0) pages.last_definition = pages.batch.def_levels.getLastOrNull() orelse pages.last_definition;
        if (pages.cursor.left == 0) decode.finishDataPage(ctx, &pages.batch, &pages.cursor) catch |err| return stored.failure orelse err;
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
                .max_page_bytes = options.max_uncompressed_page_bytes,
                .max_decode_bytes = @min(options.max_decode_bytes orelse reader_mod.default_column_decode_bytes, limits.max_decode_bytes),
                .borrow_values = pages.borrow_values,
            },
        };
    }

    /// Parses the header of the page at `pos`, which must lie before `end`, and moves
    /// `pos` past it. The header is read in as many bytes as it takes, up to the limit.
    fn readHeader(pages: *PageReader, limits: Limits) Error!page.Header {
        const allocator = pages.reader.gpa;
        const limit: usize = @intCast(@min(pages.end - pages.pos, limits.max_header_bytes));
        var size: usize = @min(limit, 128);
        const parsed = while (true) {
            try pages.header_bytes.ensureTotalCapacityPrecise(allocator, size);
            pages.header_bytes.items.len = size;
            try pages.readAhead(limits, pages.header_bytes.items, pages.pos);
            const result = page.parseHeader(pages.header_bytes.items) catch |err| {
                if (err != error.InvalidThrift or size == limit) return if (size == limits.max_header_bytes) error.HeaderTooLarge else err;
                size = @min(limit, size *| 2);
                continue;
            };
            break result;
        };
        pages.pos += parsed.len;
        return parsed.header;
    }

    /// After the chunk's last value, the pages must fill its declared size: any bytes
    /// left before it are empty pages. Only a chunk with values is checked, and a
    /// filtered (indexed) read does not reach the end of its chunk.
    fn checkTail(pages: *PageReader, limits: Limits) Error!void {
        if (pages.tail_checked or pages.locations.len > 0) return;
        pages.tail_checked = true;
        while (pages.pos < pages.declared) {
            const header = try pages.readHeader(limits);
            if (header.compressed_size > pages.end - pages.pos) return error.Truncated;
            try decode.checkTrailingPage(header);
            pages.pos += header.compressed_size;
        }
    }

    /// Reads the next page of the chunk. A dictionary is decoded into the
    /// scratch; a data page starts the cursor, and its entries are decoded by `fill`.
    fn readPage(pages: *PageReader, limits: Limits) Error!void {
        const allocator = pages.reader.gpa;
        if (pages.pos == pages.end or pages.pos >= pages.declared) return error.Truncated;
        const header = try pages.readHeader(limits);
        if (header.compressed_size > limits.max_stored_page_bytes or header.uncompressed_size > pages.reader.options.max_uncompressed_page_bytes) return error.PageTooLarge;
        if (header.compressed_size > pages.end - pages.pos) return error.Truncated;
        var pieces: ?PieceReader = null;
        const windowed = !pages.dictionary and decode.readsWindow(pages.compression, pages.column, header);
        pages.stored_at = pages.pos;
        const payload: []const u8 = switch (pages.reader.source) {
            .buffer => |bytes| bytes[@intCast(pages.pos)..][0..header.compressed_size],
            .file => blk: {
                const buffer = pages.payloadBuffer(header, limits);
                if (windowed) {
                    // The checksum covers the whole page, whose values are used before its end is read.
                    if (pages.reader.options.verify_checksums and header.crc != null) {
                        try buffer.ensureTotalCapacityPrecise(allocator, piece_bytes);
                        var whole: PieceReader = .init(pages, header, buffer.allocatedSlice()[0..piece_bytes]);
                        try whole.check(header);
                    }
                    break :blk &.{};
                }
                if (pages.inPieces(header)) {
                    try buffer.ensureTotalCapacityPrecise(allocator, piece_bytes);
                    pieces = .init(pages, header, buffer.allocatedSlice()[0..piece_bytes]);
                    break :blk &.{};
                }
                try buffer.ensureTotalCapacityPrecise(allocator, header.compressed_size);
                buffer.items.len = header.compressed_size;
                try pages.readAhead(limits, buffer.items, pages.pos);
                break :blk buffer.items;
            },
        };
        pages.pos += header.compressed_size;
        const count: u64 = header.valueCount();
        if (count > pages.remaining) return error.CorruptPage;
        var ctx = pages.context(limits);
        if (pieces) |*source| ctx.pieces = source.interface();
        var stored: StoredReader = .{ .pages = pages, .buffer = limits.payloads orelse &pages.stored };
        if (windowed) ctx.stored = stored.source();
        switch (header.page_type) {
            .dictionary_page => {
                if (pages.seen_dictionary or pages.seen_data) return error.CorruptPage;
                pages.seen_dictionary = true;
                pages.held_dictionary = null;
                if (pieces == null) try decode.checkPage(ctx.options, header, payload);
                const decoded = decode.decodeDictionary(ctx, &pages.batch, header, payload);
                if (pieces) |*source| try source.check(header);
                try decoded;
            },
            .data_page, .data_page_v2 => {
                // An indexed page must hold the rows its index gives, or the leaves of a row
                // group would disagree about where rows start. A flat leaf's entries are its
                // rows. A repeated leaf's page holds the records its index gives, which are
                // counted from the page's repetition levels once the page is started.
                var records: ?u64 = null;
                if (pages.locations.len > 0) {
                    const page_index = pages.next_page - 1;
                    const first_row: u64 = @intCast(pages.locations[page_index].first_row);
                    const next_row: u64 = if (page_index + 1 < pages.locations.len) @intCast(pages.locations[page_index + 1].first_row) else pages.rows;
                    if (next_row < first_row) return error.CorruptPage;
                    if (pages.column.max_repetition_level == 0) {
                        if (count != next_row - first_row) return error.CorruptPage;
                    } else {
                        records = next_row - first_row;
                    }
                }
                pages.seen_data = true;
                const current: page.Page = .{ .header = header, .payload = payload, .offset = 0 };
                if (pieces == null and !(windowed and pages.reader.source == .file)) try decode.checkPage(ctx.options, header, payload);
                const started = decode.startDataPage(ctx, &pages.batch, &pages.cursor, current);
                if (pieces) |*source| try source.check(header);
                _ = started catch |err| return stored.failure orelse err;
                if (records) |expected| try decode.checkRecords(pages.context(limits), &pages.batch, &pages.cursor, count, expected);
                pages.remaining -= count;
                if (count == 0) decode.finishDataPage(ctx, &pages.batch, &pages.cursor) catch |err| return stored.failure orelse err;
            },
            .index_page => {},
            _ => return error.UnsupportedPage,
        }
        if (count > 0 and pages.remaining == 0) try pages.checkTail(limits);
    }

    /// Whether a page is read from its file while it is decompressed, so that its
    /// stored bytes are never held whole. A version 2 data page is not: its levels are
    /// stored before the compressed values, and the cursor reads them in place.
    fn inPieces(pages: *const PageReader, header: page.Header) bool {
        if (!codec.readsPieces(pages.compression) or header.compressed_size <= piece_bytes) return false;
        return header.page_type == .data_page or header.page_type == .dictionary_page;
    }

    /// The buffer a stored page is read into. A dictionary page is copied out
    /// of its payload, and a compressed version 1 data page is decompressed
    /// from it, so once the call returns nothing refers to either payload; those
    /// pages use the shared buffer when the caller has one. Other pages keep
    /// their payload for the cursor, across calls, in the leaf's own buffer.
    fn payloadBuffer(pages: *PageReader, header: page.Header, limits: Limits) *std.ArrayList(u8) {
        const shared = limits.payloads orelse return &pages.stored;
        const transient = header.page_type == .dictionary_page or (header.page_type == .data_page and pages.compression != .uncompressed);
        return if (transient) shared else &pages.stored;
    }

    /// `readAt` that takes what an earlier read of a file source already holds, and reads
    /// on past `destination` when that is small.
    fn readAhead(pages: *PageReader, limits: Limits, destination: []u8, offset: u64) reader_mod.ReadError!void {
        const ahead = limits.ahead orelse return pages.readAt(destination, offset);
        if (pages.reader.source != .file) return pages.readAt(destination, offset);
        const held = ahead.at(offset);
        const taken = @min(held.len, destination.len);
        @memcpy(destination[0..taken], held[0..taken]);
        const rest = destination[taken..];
        if (rest.len == 0) return;
        const from = offset + taken;
        const reach: usize = @intCast(@min(ReadAhead.size, pages.ahead_end -| from));
        if (reach <= rest.len) return pages.readAt(rest, from);
        try ahead.bytes.ensureTotalCapacityPrecise(pages.reader.gpa, ReadAhead.size);
        // Nothing is held until the read succeeds.
        ahead.bytes.items.len = 0;
        const target = ahead.bytes.allocatedSlice()[0..reach];
        try pages.readAt(target, from);
        ahead.start = from;
        ahead.bytes.items.len = reach;
        @memcpy(rest, target[0..rest.len]);
    }

    fn readAt(pages: *PageReader, destination: []u8, offset: u64) reader_mod.ReadError!void {
        switch (pages.reader.source) {
            .buffer => |bytes| @memcpy(destination, bytes[@intCast(offset)..][0..destination.len]),
            .file => |file| try file.read(destination, offset),
        }
    }
};

/// Bytes read at a time from a page that is decompressed as it is read.
pub const piece_bytes = 256 * 1024;

/// Reads the stored bytes of the page that a leaf decodes through a window.
const StoredReader = struct {
    pages: *PageReader,
    /// Where the bytes of a file go. The leaves of a stream share it.
    buffer: *std.ArrayList(u8),
    failure: ?reader_mod.ReadError = null,

    fn source(stored: *StoredReader) snappy_window.Source {
        return .{ .context = stored, .read = read };
    }

    fn read(context: *anyopaque, offset: usize, size: usize) ?[]const u8 {
        const stored: *StoredReader = @ptrCast(@alignCast(context));
        const pages = stored.pages;
        const at = pages.stored_at + offset;
        if (pages.reader.source == .buffer) return pages.reader.source.buffer[@intCast(at)..][0..size];
        const buffer = stored.buffer;
        buffer.ensureTotalCapacityPrecise(pages.reader.gpa, @min(size, piece_bytes)) catch |err| {
            stored.failure = err;
            return null;
        };
        const bytes = buffer.allocatedSlice()[0..@min(size, piece_bytes)];
        pages.readAt(bytes, at) catch |err| {
            stored.failure = err;
            return null;
        };
        return bytes;
    }
};

/// Reads the stored bytes of one page in pieces for `codec.decompressPieces`.
const PieceReader = struct {
    pages: *PageReader,
    buffer: []u8,
    pos: u64,
    left: usize,
    /// Bytes of the piece that `buffer` holds.
    held: usize = 0,
    /// The checksum of the pieces read so far, when the page has one to compare.
    crc: ?u32,
    failure: ?reader_mod.ReadError = null,

    /// The reader's position must be at the page's first stored byte.
    fn init(pages: *PageReader, header: page.Header, buffer: []u8) PieceReader {
        const checked = pages.reader.options.verify_checksums and header.crc != null;
        return .{ .pages = pages, .buffer = buffer, .pos = pages.pos, .left = header.compressed_size, .crc = if (checked) crc32.initial else null };
    }

    /// The pieces as the codec takes them. The PieceReader must outlive them.
    fn interface(source: *PieceReader) codec.Pieces {
        return .{ .context = source, .next = next, .len = source.left };
    }

    fn next(context: *anyopaque, unread: usize) ?[]const u8 {
        const source: *PieceReader = @ptrCast(@alignCast(context));
        @memmove(source.buffer[0..unread], source.buffer[source.held - unread ..][0..unread]);
        const new = source.buffer[unread..][0..@min(source.buffer.len - unread, source.left)];
        source.pages.readAt(new, source.pos) catch |err| {
            source.failure = err;
            return null;
        };
        source.pos += new.len;
        source.left -= new.len;
        if (source.crc) |crc| source.crc = crc32.update(crc, new);
        source.held = unread + new.len;
        return source.buffer[0..source.held];
    }

    /// Called once the page was decoded, before its values or the decoder's error are
    /// used: a failed read and a wrong checksum explain either.
    fn check(source: *PieceReader, header: page.Header) Error!void {
        if (source.failure) |failure| return failure;
        if (source.crc == null) return;
        // A page that the decoder refused early has bytes left that the checksum covers.
        while (source.left > 0) _ = next(source, 0) orelse return source.failure.?;
        if (source.crc.? != header.crc.?) return error.PageChecksumMismatch;
    }
};

/// Decodes every entry of leaf `column_index` in `row_group` into `batch`,
/// which is replaced. The chunk goes through the loop that cursors use, so
/// every limit and check applies, except the index checks, which need the
/// chunk's OffsetIndex. The reader's decode scratch and the batch are lent to
/// the loop and returned on every path, including failure.
pub fn readWhole(
    reader: *reader_mod.Reader,
    allocator: std.mem.Allocator,
    row_group: usize,
    column_index: usize,
    layout: batch_mod.Layout,
    batch: *batch_mod.ColumnChunk,
) Error!void {
    var pages = try PageReader.init(reader, row_group, column_index);
    defer pages.deinit();
    pages.allocator = allocator;
    pages.layout = layout;
    std.mem.swap(decode.Scratch, &pages.scratch, &reader.scratch);
    std.mem.swap(batch_mod.ColumnChunk, &pages.batch, batch);
    defer {
        std.mem.swap(batch_mod.ColumnChunk, &pages.batch, batch);
        std.mem.swap(decode.Scratch, &pages.scratch, &reader.scratch);
    }
    pages.rewind();
    if (pages.total > std.math.maxInt(u32)) return error.ChunkTooLarge;
    switch (pages.column.physical_type) {
        .boolean, .int32, .int64, .int96, .float, .double, .byte_array, .fixed_len_byte_array => {},
        _ => return error.UnsupportedPhysicalType,
    }
    const limits = wholeLimits(reader);
    decode.setColumn(&pages.batch, pages.column, layout);
    try decode.reserveChunk(pages.context(limits), &pages.batch, @intCast(pages.total));
    while (try pages.fill(limits, std.math.maxInt(usize)) != 0) {}
}

/// Limits of a whole-column read. Stored pages are bounded by the page size
/// option, headers by `max_header_bytes`, and the decode budget is the reader's.
fn wholeLimits(reader: *const reader_mod.Reader) Limits {
    return .{
        .max_stored_page_bytes = reader.options.max_uncompressed_page_bytes,
        .max_header_bytes = reader.options.max_header_bytes,
        .max_decode_bytes = reader.options.max_decode_bytes orelse reader_mod.default_column_decode_bytes,
    };
}

/// An INDEX_PAGE header with a 4-byte body.
const test_index_page = [_]u8{
    0x15, 0x02, // type: INDEX_PAGE
    0x15, 0x08, // uncompressed_page_size: 4
    0x15, 0x08, // compressed_page_size: 4
    0x3c, 0x00, // index_page_header: an empty struct
    0x00, // end of the PageHeader
    0xde, 0xad, 0xbe, 0xef, // the index page's body
};

test "[unit] - [page reader]: a seek reads the index and dictionary pages before the first location" {
    const gpa = std.testing.allocator;
    const writer_mod = @import("writer.zig");
    var values: batch_mod.ColumnChunk = .{ .physical_type = .int32, .len = 8, .value_count = 8, .row_count = 8 };
    defer values.deinit(gpa);
    try values.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i32{ 1, 2, 3, 4, 5, 6, 7, 8 }));
    const limits: Limits = .{ .max_stored_page_bytes = 1 << 20, .max_header_bytes = 1 << 10, .max_decode_bytes = 1 << 20 };
    for ([_]writer_mod.DictionaryPolicy{ .off, .all }) |dictionary| {
        // Eight required INT32 rows in one data page, after a dictionary page with `.all`.
        var out: std.Io.Writer.Allocating = .init(gpa);
        defer out.deinit();
        {
            var writer = try writer_mod.Writer.init(gpa, &out.writer, &.{.{ .name = "v", .physical_type = .int32, .nullable = false }}, .{ .dictionary = dictionary, .page_index = false });
            defer writer.deinit();
            try writer.beginRowGroup(8);
            try writer.appendColumn(.{ .batch = &values, .offset = 0, .len = 8 });
            try writer.endColumn();
            try writer.finish();
        }
        const file = out.written();
        var original = try reader_mod.openBuffer(gpa, file, .{});
        defer original.deinit();
        const chunk = original.metadata.row_groups[0].columns[0];
        try std.testing.expectEqual(dictionary == .all, chunk.dictionary_page_offset != null);
        // The index page goes where the chunk started, and the chunk is declared from
        // it, as the stale offsets of the footer already say.
        const start: usize = @intCast(chunk.dictionary_page_offset orelse chunk.data_page_offset);
        var spliced: std.ArrayList(u8) = .empty;
        defer spliced.deinit(gpa);
        try spliced.appendSlice(gpa, file[0..start]);
        try spliced.appendSlice(gpa, &test_index_page);
        try spliced.appendSlice(gpa, file[start..]);
        var reader = try reader_mod.openBuffer(gpa, spliced.items, .{});
        defer reader.deinit();
        const spliced_chunk = &reader.metadata.row_groups[0].columns[0];
        spliced_chunk.total_compressed_size += test_index_page.len;
        if (spliced_chunk.dictionary_page_offset != null) spliced_chunk.data_page_offset += test_index_page.len;
        const first_data = chunk.data_page_offset + test_index_page.len;

        var pages = try PageReader.init(&reader, 0, 0);
        defer pages.deinit();
        const locations = [_]metadata.PageLocation{.{ .offset = first_data, .compressed_size = 0, .first_row = 0 }};
        try std.testing.expectEqual(@as(u64, 3), try pages.seek(limits, &locations, 8, 3, 8));
        try pages.readWindow(limits, 8);
        const read = try pages.batch.values(i32);
        try std.testing.expectEqual(@as(usize, 8), read.len);
        for (read, 1..) |value, expected| try std.testing.expectEqual(@as(i32, @intCast(expected)), value);

        // A location past the first data page leaves a data page before it: corrupt.
        pages.rewind();
        const late = [_]metadata.PageLocation{.{ .offset = @intCast(spliced.items.len), .compressed_size = 0, .first_row = 0 }};
        try std.testing.expectError(error.CorruptPage, pages.seek(limits, &late, 8, 3, 8));
    }
}

test "[unit] - [page reader]: a large Snappy page is never held whole, stored or decompressed" {
    const gpa = std.testing.allocator;
    const writer_mod = @import("writer.zig");
    const rows = 40_000;
    var values: batch_mod.ColumnChunk = .{ .physical_type = .int64, .len = rows, .value_count = rows, .row_count = rows };
    defer values.deinit(gpa);
    var prng: std.Random.DefaultPrng = .init(1);
    prng.random().bytes(try values.value_bytes.addManyAsSlice(gpa, rows * 8));
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var writer = try writer_mod.Writer.init(gpa, &out.writer, &.{.{ .name = "v", .physical_type = .int64, .nullable = false }}, .{ .compression = .snappy, .max_page_rows = rows });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = &values, .offset = 0, .len = rows }});
    try writer.finish();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "page.parquet", .data = out.written() });
    const file = try tmp.dir.openFile(std.testing.io, "page.parquet", .{});
    defer file.close(std.testing.io);
    var reader = try reader_mod.openFile(gpa, std.testing.io, file, .{});
    defer reader.deinit();

    var pages = try PageReader.init(&reader, 0, 0);
    defer pages.deinit();
    const limits: Limits = .{ .max_stored_page_bytes = 1 << 20, .max_header_bytes = 1 << 10, .max_decode_bytes = 1 << 20 };
    var read: usize = 0;
    while (pages.pending() > 0) {
        try pages.readWindow(limits, rows);
        read += pages.batch.len;
        try std.testing.expect(pages.scratch.decompressed.capacity <= snappy_window.capacity and pages.stored.capacity <= piece_bytes);
    }
    try std.testing.expectEqual(@as(usize, rows), read);
}
