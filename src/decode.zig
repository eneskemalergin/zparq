//! From the stored pages of a column chunk to its values: the steps that decode a page, their
//! kernels, and the reader that walks the pages of a chunk.
//!
//! Decodes column chunks into `ColumnChunk` values.
//!
//! A data page decodes in steps. `startDataPage` validates the page and keeps
//! its decompressed body, and a `Cursor` records where each level and value
//! decoder stands. `decodeEntries` then appends the next entries of that page
//! to a batch, so a leaf holds the values its caller asked for rather than a
//! whole page. Of a large Snappy page the body is not held whole either: the
//! cursor reads it through a window (`snappy.Window`). Dictionaries stay in
//! `Scratch` for the whole chunk, and every page is decoded from the cursor
//! alone. A `PageReader` drives these steps for every read, whole chunks
//! included.
//!
//! Value kernels of page decoding: dictionary gathers, BYTE_STREAM_SPLIT
//! scatters, and the expansion of dense values into spaced slots, each over a
//! validity range of the batch.
//!
//! Walks the pages of one leaf column chunk and decodes them into a batch.
//! Whole-column reads, cursors, and record readers all share this path, so a
//! page is checked the same way whichever caller reads it.
//!
//! A `PageReader` borrows its Reader and input until deinit. `fill` appends
//! the next entries of the chunk to its batch, reading the next page when the
//! current one is spent; `readWindow` empties the batch first. The decoded
//! entries of a leaf therefore follow its callers' windows, not the page
//! size. Stored-page and header buffers are reused across pages and rewinds. A
//! large Snappy page is decompressed as its values are read,
//! and one whose values do not lie in reading order is read from a file in pieces
//! while it is decompressed.
//! Limits are passed per call, so a caller that owns several readers can
//! share one decode budget. `readWhole` runs the same loop over a whole chunk
//! into a caller's batch.
//!
//! `seek` starts a chunk with an OffsetIndex at a row and stops it before a
//! later row, so a filtered stream reads only the pages of the rows it selects.

const std = @import("std");

const reader_mod = @import("reader.zig");
const bits = @import("bits.zig");
const codec = @import("codec.zig");
const encodings = @import("encodings.zig");
const memory = @import("memory.zig");
const metadata = @import("metadata.zig");
const snappy = @import("snappy.zig");

const ColumnChunk = reader_mod.ColumnChunk;
const Layout = reader_mod.Layout;
const Column = metadata.Column;

pub const Error = error{
    CorruptPage,
    Truncated,
    InvalidThrift,
    PageTooLarge,
    PageChecksumMismatch,
    ChunkTooLarge,
    DecodeTooLarge,
    DictionaryTooLarge,
    UnsupportedEncoding,
    UnsupportedCompression,
    UnsupportedPhysicalType,
    UnsupportedPage,
    DecompressedSizeMismatch,
    CorruptCompressedData,
    OutOfMemory,
};

const Options = struct {
    verify_checksums: bool = true,
    max_page_bytes: u32 = 64 * 1024 * 1024,
    max_decode_bytes: usize = std.math.maxInt(usize),
    /// Lets a PLAIN fixed-width step whose entries all hold values, decoded
    /// into an empty batch, borrow its values from the page body instead of
    /// copying them (`ColumnChunk.borrowed_values`). The caller keeps the body
    /// unchanged while the batch holds them: a column cursor reads its next
    /// page only after it clears its batch.
    borrow_values: bool = false,
};

/// Byte buffer aligned for the fixed-width values it holds.
const DecodeBuffer = std.array_list.Aligned(u8, .@"16");

/// Where one chunk dictionary entry sits in the window's dictionary. The entry
/// is mapped while `stamp` equals the scratch's generation.
const DictSlot = struct { index: u32 = 0, stamp: u32 = 0 };

/// Decode buffers reused across pages and chunks.
pub const Scratch = struct {
    /// The body of a compressed page, or the part of it that the cursor's window holds.
    decompressed: DecodeBuffer = .empty,
    /// The level sections of a page that is read through a window, which moves past them.
    level_bytes: std.ArrayList(u8) = .empty,
    /// Whether a window met a copy from before it, see `snappy.Window.slides`.
    slides: bool = false,
    indices: std.ArrayList(u32) = .empty,
    levels: std.ArrayList(u16) = .empty,
    bitmap: std.ArrayList(u8) = .empty,
    dict_values: DecodeBuffer = .empty,
    dict_ends: std.ArrayList(u32) = .empty,
    dict_count: usize = 0,
    /// Chunk dictionary entry to window dictionary entry, for dictionary output.
    dict_map: std.ArrayList(DictSlot) = .empty,
    /// The generation that `dict_map` entries must carry to be mapped. Bumped
    /// whenever the window's dictionary is renumbered.
    dict_generation: u32 = 1,
    /// The last byte array decoded in the current page: the prefix source of
    /// the next delta byte array.
    previous: std.ArrayList(u8) = .empty,
    /// Byte arrays of a delta-encoded fixed-length column, before they are
    /// copied into value slots.
    temp_bytes: std.ArrayList(u8) = .empty,
    temp_ends: std.ArrayList(u32) = .empty,
    codec: codec.Scratch = .{},

    pub fn deinit(scratch: *Scratch, allocator: std.mem.Allocator) void {
        scratch.codec.deinit(allocator);
        scratch.decompressed.deinit(allocator);
        scratch.level_bytes.deinit(allocator);
        scratch.indices.deinit(allocator);
        scratch.levels.deinit(allocator);
        scratch.bitmap.deinit(allocator);
        scratch.dict_values.deinit(allocator);
        scratch.dict_ends.deinit(allocator);
        scratch.dict_map.deinit(allocator);
        scratch.previous.deinit(allocator);
        scratch.temp_bytes.deinit(allocator);
        scratch.temp_ends.deinit(allocator);
        scratch.* = undefined;
    }

    /// Ends the numbering of the window's dictionary: its entries are about to
    /// move, so no chunk entry stays mapped to a position it no longer has.
    pub fn renumberDictionary(scratch: *Scratch) void {
        scratch.dict_generation +%= 1;
        if (scratch.dict_generation == 0) {
            @memset(scratch.dict_map.items, .{});
            scratch.dict_generation = 1;
        }
    }

    /// Swaps the buffers that one decode call fills and drops within the call:
    /// the index, level, bitmap, and delta temporaries. Decoders that take
    /// turns swap one shared set in and out, so they share its capacity.
    pub fn swapStep(scratch: *Scratch, other: *Scratch) void {
        std.mem.swap(@TypeOf(scratch.indices), &scratch.indices, &other.indices);
        std.mem.swap(@TypeOf(scratch.levels), &scratch.levels, &other.levels);
        std.mem.swap(@TypeOf(scratch.bitmap), &scratch.bitmap, &other.bitmap);
        std.mem.swap(@TypeOf(scratch.temp_bytes), &scratch.temp_bytes, &other.temp_bytes);
        std.mem.swap(@TypeOf(scratch.temp_ends), &scratch.temp_ends, &other.temp_ends);
    }

    /// Bytes of capacity of the buffers that `swapStep` moves.
    pub fn stepBytes(scratch: *const Scratch) u128 {
        var used: u128 = 0;
        inline for (.{ scratch.indices, scratch.levels, scratch.bitmap, scratch.temp_bytes, scratch.temp_ends }) |list| {
            used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
        }
        return used;
    }
};

/// Bytes of retained capacity that a decode into `batch` counts against its
/// decode budget: the batch and scratch buffers, before any growth.
pub fn retainedBytes(batch: *const ColumnChunk, scratch: *const Scratch) u128 {
    var used: u128 = batchBytes(batch) + dictionaryBytes(batch);
    inline for (.{ scratch.decompressed, scratch.level_bytes, scratch.indices, scratch.levels, scratch.bitmap, scratch.dict_values, scratch.dict_ends, scratch.dict_map, scratch.previous, scratch.temp_bytes, scratch.temp_ends }) |list| {
        used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
    }
    return used;
}

/// Bytes of capacity held by the buffers of `batch`, except its dictionary offsets.
pub fn batchBytes(batch: *const ColumnChunk) u128 {
    var used: u128 = 0;
    inline for (.{ batch.validity_bits, batch.value_bytes, batch.offsets, batch.bytes, batch.def_levels, batch.rep_levels }) |list| {
        used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
    }
    return used;
}

/// Bytes of capacity held by the dictionary offsets of `batch`. Only a
/// dictionary batch holds any, so a plain batch counts zero here.
pub fn dictionaryBytes(batch: *const ColumnChunk) u128 {
    return @as(u128, batch.dict_offsets.capacity) * @sizeOf(u32);
}

/// Allocators, scratch, and column of one decoding call. `allocator` grows
/// batches; `scratch_allocator` grows `scratch` and codec state.
const Context = struct {
    allocator: std.mem.Allocator,
    scratch_allocator: std.mem.Allocator,
    scratch: *Scratch,
    column: Column,
    compression: metadata.Codec,
    options: Options,
    /// The stored bytes of the page being started, when they are read as they are
    /// decompressed. The page's payload is then empty.
    pieces: ?codec.Pieces = null,
    /// The stored bytes of the page being decoded, when its body is read through a window.
    stored: ?snappy.WindowSource = null,
};

/// Decoder of one level section.
const Levels = union(enum) {
    none,
    rle: encodings.RleDecoder,
    msb: encodings.MsbDecoder,

    fn decode(levels: *Levels, out: []u16, max_level: u16) Error!void {
        switch (levels.*) {
            .none => return error.CorruptPage,
            .rle => |*decoder| try decoder.decode(u16, out),
            .msb => |*decoder| try decoder.decode(u16, out),
        }
        try checkLevels(out, max_level);
    }
};

/// Where the decoders of one data page stand. The page body stays valid until
/// the page is finished; the decoders keep offsets into it.
const Cursor = struct {
    /// Entries of the page not decoded yet.
    left: usize = 0,
    encoding: metadata.Encoding = .plain,
    rep: Levels = .none,
    def: Levels = .none,
    /// Value section, after the level sections.
    body: []const u8 = &.{},
    /// Byte offset of the next value in `body`; for BOOLEAN PLAIN, a bit offset.
    pos: usize = 0,
    /// Whether `pos` counts bits: a BOOLEAN PLAIN value section.
    plain_bits: bool = false,
    /// Present values decoded so far, and the page's present count, which is
    /// the stride of BYTE_STREAM_SPLIT lanes.
    present_done: usize = 0,
    present_total: usize = 0,
    /// Dictionary indices, or the values of a BOOLEAN RLE page.
    indices: ?encodings.RleDecoder = null,
    /// DELTA_BINARY_PACKED values; delta lengths; suffix lengths of a delta
    /// byte array; prefix lengths of a delta byte array.
    values: encodings.DeltaDecoder = .{ .src = &.{} },
    lengths: encodings.DeltaDecoder = .{ .src = &.{} },
    prefixes: encodings.DeltaDecoder = .{ .src = &.{} },
    /// Byte offset of the next byte-array data of a delta encoding.
    data_pos: usize = 0,
    /// The part of the page that is in memory, when that is not all of it. `body` is then what
    /// it holds of the values, and `values_at` is where that begins in the page.
    window: ?snappy.Window = null,
    values_at: usize = 0,
};

/// Pages from this size on are read through a window. Little would be gained for a smaller one.
const window_from = 128 * 1024;

/// Entries that one step decodes from a window at most. It keeps what a step reads of the page
/// within the window.
const window_step = 4096;

/// Whether the page that `header` describes is read through a window. Its values must lie in
/// the order in which they are decoded.
fn readsWindow(compression: metadata.Codec, column: Column, header: metadata.PageHeader) bool {
    if (compression != .snappy or header.uncompressed_size < window_from) return false;
    const info = header.data orelse return false;
    if (header.page_type != .data_page or column.physical_type == .boolean) return false;
    if (column.max_repetition_level > 0 and info.repetition_level_encoding != .rle) return false;
    if (column.max_definition_level > 0 and info.definition_level_encoding != .rle) return false;
    return switch (info.encoding) {
        .plain, .plain_dictionary, .rle_dictionary => true,
        else => false,
    };
}

/// One decoding step: the context, the batch appended to, and the cursor.
const Step = struct {
    ctx: Context,
    batch: *ColumnChunk,
    cursor: *Cursor,
};

const Counts = struct {
    /// Entries at the maximum definition level.
    present: usize,
    /// Value slots the entries add to the batch.
    slots: usize,
};

/// Entries counted per step when a page is counted for BYTE_STREAM_SPLIT.
const count_step = 4096;

/// Reserves the batch buffers for a whole chunk of `entries` entries, so a chunk
/// whose footer count overstates its size fails against the decode budget before
/// any page is read. The batch must already carry the column's layout.
fn reserveChunk(ctx: Context, batch: *ColumnChunk, entries: usize) Error!void {
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    reserveInner(inner, batch, entries) catch |err| return guard.map(err);
}

fn reserveInner(ctx: Context, batch: *ColumnChunk, entries: usize) Error!void {
    const allocator = ctx.allocator;
    const bitmap_len = entries / 8 + 1;
    if (batch.max_definition_level > 0 and batch.layout == .spaced) try batch.validity_bits.ensureTotalCapacity(allocator, bitmap_len);
    switch (batch.physical_type) {
        .boolean => try batch.value_bytes.ensureTotalCapacity(allocator, bitmap_len),
        .byte_array => {
            try batch.offsets.ensureTotalCapacity(allocator, entries + 1);
            if (batch.offsets.items.len == 0) batch.offsets.appendAssumeCapacity(0);
        },
        else => {
            const len = std.math.mul(usize, entries, try valueWidth(batch)) catch return error.ChunkTooLarge;
            try batch.value_bytes.ensureTotalCapacity(allocator, len);
        },
    }
    if (batch.max_definition_level > 1 or batch.max_repetition_level > 0) try batch.def_levels.ensureTotalCapacity(allocator, entries);
    if (batch.max_repetition_level > 0) try batch.rep_levels.ensureTotalCapacity(allocator, entries);
}

/// Checks a page that follows a chunk's last value. The pages of a chunk fill its
/// declared size, so what follows the values is an index page or an empty data page.
fn checkTrailingPage(header: metadata.PageHeader) Error!void {
    switch (header.page_type) {
        .index_page => {},
        .data_page, .data_page_v2 => if (header.valueCount() != 0) return error.CorruptPage,
        else => return error.CorruptPage,
    }
}

/// Checks a page against the page size limit and, when enabled, its CRC.
fn checkPage(options: Options, header: metadata.PageHeader, payload: []const u8) Error!void {
    if (header.uncompressed_size > options.max_page_bytes) return error.PageTooLarge;
    if (options.verify_checksums and !metadata.checksumMatches(header, payload)) return error.PageChecksumMismatch;
}

/// Sets the column fields of `batch` for `column` and keeps its values.
fn setColumn(batch: *ColumnChunk, column: Column, layout: Layout) void {
    batch.physical_type = column.physical_type;
    batch.type_length = if (column.physical_type == .fixed_len_byte_array) @intCast(column.type_length) else 0;
    batch.max_definition_level = column.max_definition_level;
    batch.max_repetition_level = column.max_repetition_level;
    batch.element_definition_level = column.element_definition_level;
    batch.layout = layout;
}

/// Decodes a dictionary page into the chunk's dictionary in `ctx.scratch`.
/// The caller validates page order and keeps the dictionary until the chunk ends.
fn decodeDictionary(ctx: Context, batch: *const ColumnChunk, header: metadata.PageHeader, payload: []const u8) Error!void {
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    decodeDictionaryInner(inner, header, payload, batch.dictionary) catch |err| return guard.map(err);
}

/// Validates a data page and starts decoding it: keeps its body and level
/// and value decoders in `cursor`, and returns its entry count. No entries
/// are decoded until `decodeEntries` is called.
fn startDataPage(ctx: Context, batch: *const ColumnChunk, cursor: *Cursor, current: metadata.Page) Error!usize {
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    return startDataPageInner(inner, cursor, current) catch |err| return guard.map(err);
}

/// Appends the next `n` entries of the page in `cursor` to `batch`. `n` must
/// not exceed `cursor.left`. `previous` is the definition level of the chunk's
/// entry before them, or null for its first entries, which must start a record; a
/// leaf without repetition ignores it.
fn decodeEntries(ctx: Context, batch: *ColumnChunk, cursor: *Cursor, n: usize, previous: ?u16) Error!void {
    if (n > cursor.left) return error.CorruptPage;
    if (n == 0) return;
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    decodeEntriesInner(inner, batch, cursor, n, previous) catch |err| return guard.map(err);
}

/// The bytes that fastparquet writes after the values of each page.
const fastparquet_padding: [8]u8 = @splat(0);

/// Checks that a page ended with all of its entries and values, and reads what is left of one
/// that is read through a window.
fn finishDataPage(ctx: Context, batch: *ColumnChunk, cursor: *Cursor) Error!void {
    if (cursor.window == null) return checkEnd(cursor);
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    finishWindow(.{ .ctx = inner, .batch = batch, .cursor = cursor }) catch |err| return guard.map(err);
}

fn finishWindow(step: Step) Error!void {
    const window = &step.cursor.window.?;
    if (window.end < window.size) try keepLent(step);
    // Whether more than the padding follows the values takes a byte more to see.
    if (step.cursor.encoding == .plain) try moveWindow(step, step.cursor.pos, fastparquet_padding.len + 1);
    try checkEnd(step.cursor);
    try window.finish(step.ctx.scratch_allocator, &step.ctx.scratch.decompressed, step.ctx.stored.?);
}

fn checkEnd(cursor: *Cursor) Error!void {
    if (cursor.left != 0) return error.CorruptPage;
    switch (cursor.encoding) {
        .delta_binary_packed => try cursor.values.finish(),
        .delta_length_byte_array => try cursor.lengths.finish(),
        .delta_byte_array => {
            try cursor.prefixes.finish();
            try cursor.lengths.finish();
        },
        .byte_stream_split => if (cursor.present_done != cursor.present_total) return error.CorruptPage,
        // A PLAIN value section is exactly the present values: bytes left over
        // mean the levels or the column's nullability disagree with the page.
        .plain => {
            const used = if (cursor.plain_bits) (cursor.pos + 7) / 8 else cursor.pos;
            const rest = cursor.body[@min(used, cursor.body.len)..];
            if (used > cursor.body.len or (rest.len != 0 and !std.mem.eql(u8, rest, &fastparquet_padding))) return error.CorruptPage;
        },
        else => {},
    }
}

fn decodeDictionaryInner(ctx: Context, header: metadata.PageHeader, payload: []const u8, dictionary_output: bool) Error!void {
    const info = header.dictionary orelse return error.CorruptPage;
    if (info.encoding != .plain and info.encoding != .plain_dictionary) return error.UnsupportedEncoding;
    const count: usize = info.num_values;
    const scratch = ctx.scratch;
    // The last dictionary is over, so the new one takes its place at once. A gather reads
    // `encodings.copy_window` bytes past the start of an entry.
    scratch.dict_count = 0;
    scratch.dict_values.clearRetainingCapacity();
    const body = try decompress(ctx, payload, header.uncompressed_size, &scratch.dict_values, encodings.copy_window);
    switch (ctx.column.physical_type) {
        .boolean => return error.UnsupportedEncoding,
        .byte_array => {
            if (count > body.len / 4) return error.CorruptPage;
            try takeRoom(ctx.scratch_allocator, &scratch.dict_ends, count);
            scratch.dict_ends.items.len = count;
            if (ctx.compression == .uncompressed) {
                try decodeDictionaryByteArrays(ctx.scratch_allocator, body, scratch);
            } else {
                // The entries move to the front of the page's body, without their length prefixes.
                scratch.dict_values.items.len = try compactByteArrays(scratch.dict_values.items, scratch.dict_ends.items);
            }
            if (dictionary_output) {
                // A new chunk dictionary starts with no entry mapped.
                try scratch.dict_map.resize(ctx.scratch_allocator, count);
                @memset(scratch.dict_map.items, .{});
                scratch.dict_generation = 1;
            }
        },
        .int32, .int64, .int96, .float, .double, .fixed_len_byte_array => {
            const width = columnWidth(ctx.column);
            const len = std.math.mul(usize, count, width) catch return error.CorruptPage;
            if (len > body.len) return error.CorruptPage;
            // A decompressed body holds the values where they stay.
            if (ctx.compression == .uncompressed) {
                try takeRoom(ctx.scratch_allocator, &scratch.dict_values, len + encodings.copy_window);
                scratch.dict_values.appendSliceAssumeCapacity(body[0..len]);
            } else scratch.dict_values.items.len = len;
        },
        _ => return error.UnsupportedPhysicalType,
    }
    scratch.dict_count = count;
}

fn startDataPageInner(ctx: Context, cursor: *Cursor, current: metadata.Page) Error!usize {
    const header = current.header;
    const column = ctx.column;
    cursor.* = .{};
    ctx.scratch.previous.clearRetainingCapacity();
    var count: usize = 0;
    switch (header.page_type) {
        .data_page => {
            const info = header.data orelse return error.CorruptPage;
            const n: usize = info.num_values;
            count = n;
            try checkEncoding(column.physical_type, info.encoding);
            const body = if (ctx.stored != null) try startWindow(ctx, cursor, header) else try decompress(ctx, current.payload, header.uncompressed_size, &ctx.scratch.decompressed, 0);
            var pos: usize = 0;
            if (column.max_repetition_level > 0) cursor.rep = try levelsSection(body, &pos, info.repetition_level_encoding, column.max_repetition_level, n);
            if (column.max_definition_level > 0) cursor.def = try levelsSection(body, &pos, info.definition_level_encoding, column.max_definition_level, n);
            if (cursor.window) |*window| {
                cursor.values_at = pos;
                try window.reach(ctx.scratch_allocator, &ctx.scratch.decompressed, ctx.stored.?, pos, 1);
                try beginValues(ctx, cursor, window.held(&ctx.scratch.decompressed, pos), info.encoding, n);
            } else try beginValues(ctx, cursor, body[pos..], info.encoding, n);
        },
        .data_page_v2 => {
            const info = header.data_v2 orelse return error.CorruptPage;
            const n: usize = info.num_values;
            count = n;
            try checkEncoding(column.physical_type, info.encoding);
            const payload = current.payload;
            const rep_len: usize = info.repetition_levels_byte_length;
            const def_len: usize = info.definition_levels_byte_length;
            if (rep_len + def_len > payload.len) return error.CorruptPage;
            if (column.max_repetition_level > 0) {
                try encodings.checkCount(payload[0..rep_len], encodings.bitWidth(column.max_repetition_level), n);
                cursor.rep = .{ .rle = try encodings.RleDecoder.init(payload[0..rep_len], encodings.bitWidth(column.max_repetition_level)) };
            }
            if (column.max_definition_level > 0) {
                try encodings.checkCount(payload[rep_len..][0..def_len], encodings.bitWidth(column.max_definition_level), n);
                cursor.def = .{ .rle = try encodings.RleDecoder.init(payload[rep_len..][0..def_len], encodings.bitWidth(column.max_definition_level)) };
            }
            const stored = payload[rep_len + def_len ..];
            const levels_size = rep_len + def_len;
            const values_size = std.math.sub(usize, header.uncompressed_size, levels_size) catch return error.CorruptPage;
            // Some writers store a codec stream for an empty values section;
            // with nothing to decode, the codec is skipped.
            const body: []const u8 = if (values_size == 0)
                &.{}
            else if (info.is_compressed)
                try decompress(ctx, stored, values_size, &ctx.scratch.decompressed, 0)
            else if (stored.len == values_size)
                stored
            else
                return error.CorruptPage;
            try beginValues(ctx, cursor, body, info.encoding, n);
        },
        else => return error.UnsupportedPage,
    }
    cursor.left = count;
    return count;
}

/// Opens a window at the start of the page that `header` describes, and returns a copy of its
/// level sections.
fn startWindow(ctx: Context, cursor: *Cursor, header: metadata.PageHeader) Error![]const u8 {
    const buffer = &ctx.scratch.decompressed;
    const source = ctx.stored.?;
    const allocator = ctx.scratch_allocator;
    try takeRoom(allocator, buffer, snappy.window_capacity);
    var window: snappy.Window = try .init(source, header.compressed_size, header.uncompressed_size, ctx.scratch.slides);
    var levels: usize = 0;
    for ([_]u16{ ctx.column.max_repetition_level, ctx.column.max_definition_level }) |max_level| {
        if (max_level == 0) continue;
        if (window.size - levels < 4) return error.CorruptPage;
        try window.reach(allocator, buffer, source, 0, levels + 4);
        const len = std.mem.readInt(u32, window.held(buffer, levels)[0..4], .little);
        if (len > window.size - levels - 4) return error.CorruptPage;
        levels += 4 + @as(usize, len);
        try window.reach(allocator, buffer, source, 0, levels);
    }
    try takeRoom(allocator, &ctx.scratch.level_bytes, levels);
    ctx.scratch.level_bytes.appendSliceAssumeCapacity(window.held(buffer, 0)[0..levels]);
    cursor.window = window;
    return ctx.scratch.level_bytes.items;
}

/// Moves the window of the page in `step` on until it holds what the next `present` values
/// take. Byte arrays do so for themselves, since only their lengths tell.
noinline fn reachValues(step: Step, present: usize) Error!void {
    const cursor = step.cursor;
    try keepLent(step);
    if (cursor.encoding == .plain) {
        const width = step.batch.physical_type.fixedWidth(step.batch.type_length) orelse return;
        return moveWindow(step, cursor.pos, std.math.mul(usize, present, width) catch return error.CorruptPage);
    }
    if (present == 0) return;
    const decoder = try indexDecoder(step);
    // The first byte of the values, the width of the indices, is not the decoder's.
    const passed = cursor.body.len - decoder.bytes.len;
    // At most each value has a run of its own, of a header of up to five bytes and four for
    // the value. The decoder loads eight bytes at once.
    try moveWindow(step, passed + decoder.nextByte(), 9 * present + 64);
    const window = &cursor.window.?;
    decoder.goOn(cursor.body, window.size - window.end);
}

/// Drops the first `passed` bytes of the body, and moves the window until the body has `count`
/// bytes or goes to the end of the page.
fn moveWindow(step: Step, passed: usize, count: usize) Error!void {
    const cursor = step.cursor;
    const window = &cursor.window.?;
    const buffer = &step.ctx.scratch.decompressed;
    cursor.values_at += passed;
    cursor.pos = 0;
    try window.reach(step.ctx.scratch_allocator, buffer, step.ctx.stored.?, cursor.values_at, count);
    step.ctx.scratch.slides = window.slides;
    cursor.body = window.held(buffer, cursor.values_at);
}

/// Decodes the next `ends.len` PLAIN byte arrays, appends them to `bytes`, and writes their
/// end offsets to `ends`.
fn plainArrays(step: Step, ends: []u32, bytes: *std.ArrayList(u8)) Error!void {
    const cursor = step.cursor;
    const allocator = step.ctx.allocator;
    if (cursor.window == null) {
        const read = try encodings.decodeByteArrays(allocator, cursor.body[cursor.pos..], ends, bytes, false);
        cursor.pos += read.bytes;
        return;
    }
    var done: usize = 0;
    var ahead: usize = 4 * ends.len;
    while (done < ends.len) {
        try moveWindow(step, cursor.pos, ahead);
        const window = &cursor.window.?;
        const read = try encodings.decodeByteArrays(allocator, cursor.body, ends[done..], bytes, window.end < window.size);
        cursor.pos = read.bytes;
        done += read.values;
        // The next value goes past the window: ask for its length, or for all of it.
        const left = cursor.body[read.bytes..];
        ahead = if (left.len < 4) 4 else 4 + @as(usize, std.mem.readInt(u32, left[0..4], .little));
    }
}

/// Checks that the value encodings of a page are defined for its column type.
fn checkEncoding(physical: metadata.PhysicalType, encoding: metadata.Encoding) Error!void {
    const supported = switch (physical) {
        .boolean => encoding == .plain or encoding == .rle,
        .int32, .int64 => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary or encoding == .delta_binary_packed or encoding == .byte_stream_split,
        .float, .double => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary or encoding == .byte_stream_split,
        .int96 => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary,
        .byte_array => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary or encoding == .delta_length_byte_array or encoding == .delta_byte_array,
        .fixed_len_byte_array => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary or encoding == .delta_byte_array or encoding == .byte_stream_split,
        _ => return error.UnsupportedPhysicalType,
    };
    if (!supported) return error.UnsupportedEncoding;
}

/// The body of a page: `payload` itself when it is not compressed, and otherwise what it
/// decompresses to, in `buffer`, which then has room for `spare` more bytes.
fn decompress(ctx: Context, payload: []const u8, uncompressed_size: usize, buffer: *DecodeBuffer, spare: usize) Error![]const u8 {
    // An uncompressed body is read in place; its header must still give its size.
    if (ctx.compression == .uncompressed) return if (payload.len == uncompressed_size) payload else error.CorruptPage;
    if (!codec.isSupported(ctx.compression)) return error.UnsupportedCompression;
    try takeRoom(ctx.scratch_allocator, buffer, uncompressed_size + spare);
    buffer.items.len = uncompressed_size;
    if (ctx.pieces) |pieces| {
        try codec.decompressPieces(ctx.compression, pieces, buffer.items);
    } else {
        try codec.decompress(&ctx.scratch.codec, ctx.compression, payload, buffer.items);
    }
    return buffer.items;
}

/// Empties `buffer` and gives it room for `count` elements, and no more: a leaf holds its page
/// buffers as long as it is read.
fn takeRoom(allocator: std.mem.Allocator, buffer: anytype, count: usize) Error!void {
    buffer.clearRetainingCapacity();
    if (count <= buffer.capacity) return;
    // A buffer in huge pages is copied when it grows, so it goes before the larger one comes.
    if (memory.mayHoldHugePages(std.mem.sliceAsBytes(buffer.allocatedSlice()))) buffer.clearAndFree(allocator);
    try buffer.ensureTotalCapacityPrecise(allocator, count);
    memory.adviseHugePages(allocator, std.mem.sliceAsBytes(buffer.allocatedSlice()));
}

/// Byte width of one fixed-width value of `column`, or 0 for byte arrays and booleans.
fn columnWidth(column: Column) usize {
    return column.physical_type.fixedWidth(std.math.cast(usize, column.type_length) orelse 0) orelse 0;
}

/// Byte width of one fixed-width value slot.
fn valueWidth(batch: *const ColumnChunk) Error!usize {
    return batch.physical_type.fixedWidth(batch.type_length) orelse switch (batch.physical_type) {
        .boolean, .byte_array => 0,
        else => error.UnsupportedPhysicalType,
    };
}

/// Reads one level section of a v1 page at `pos.*`, advancing `pos` past it.
fn levelsSection(body: []const u8, pos: *usize, encoding: metadata.Encoding, max_level: u16, n: usize) Error!Levels {
    const width = encodings.bitWidth(max_level);
    switch (encoding) {
        .rle => {
            if (body.len - pos.* < 4) return error.CorruptPage;
            const len = std.mem.readInt(u32, body[pos.*..][0..4], .little);
            if (len > body.len - pos.* - 4) return error.CorruptPage;
            const section = body[pos.* + 4 ..][0..len];
            try encodings.checkCount(section, width, n);
            pos.* += 4 + @as(usize, len);
            return .{ .rle = try encodings.RleDecoder.init(section, width) };
        },
        .bit_packed => {
            const rest = body[pos.*..];
            const decoder = try encodings.MsbDecoder.init(rest, width);
            const total_bits = std.math.mul(usize, n, width) catch return error.CorruptPage;
            const bytes = (total_bits + 7) / 8;
            if (bytes > rest.len) return error.CorruptPage;
            pos.* += bytes;
            return .{ .msb = decoder };
        },
        else => return error.UnsupportedEncoding,
    }
}

/// Starts the value decoders of a page whose value section is `body`.
fn beginValues(ctx: Context, cursor: *Cursor, body: []const u8, encoding: metadata.Encoding, n: usize) Error!void {
    const column = ctx.column;
    cursor.body = body;
    cursor.encoding = encoding;
    switch (encoding) {
        .rle => {
            // BOOLEAN RLE: a four-byte length, then one-bit RLE/bit-packed values.
            if (body.len < 4) return error.CorruptPage;
            const len = std.mem.readInt(u32, body[0..4], .little);
            if (len > body.len - 4) return error.CorruptPage;
            cursor.indices = try encodings.RleDecoder.init(body[4..][0..len], 1);
        },
        .delta_binary_packed => cursor.values = .init(body),
        .delta_length_byte_array => {
            var probe: encodings.DeltaDecoder = .init(body);
            cursor.data_pos = try probe.skipAll(i32);
            cursor.lengths = .init(body);
        },
        .delta_byte_array => {
            var prefix_probe: encodings.DeltaDecoder = .init(body);
            const prefix_end = try prefix_probe.skipAll(i32);
            var suffix_probe: encodings.DeltaDecoder = .init(body[prefix_end..]);
            const suffix_bytes = try suffix_probe.skipAll(i32);
            cursor.data_pos = prefix_end + suffix_bytes;
            cursor.prefixes = .init(body);
            cursor.lengths = .init(body[prefix_end..]);
        },
        .plain => cursor.plain_bits = column.physical_type == .boolean,
        .plain_dictionary, .rle_dictionary => {
            // The index bit width is the section's first byte. It is read here,
            // not with the first index, so a page whose values are all null
            // still refuses a width that no decoder can use.
            if (body.len > 0 and body[0] > encodings.max_bit_width) return error.CorruptPage;
        },
        .byte_stream_split => {
            if (column.max_definition_level == 0) {
                cursor.present_total = n;
            } else {
                var def_copy = cursor.def;
                cursor.present_total = try countLevels(ctx, &def_copy, n, column.max_definition_level, column.max_definition_level);
            }
            const width = columnWidth(column);
            const total_bytes = std.math.mul(usize, cursor.present_total, width) catch return error.CorruptPage;
            // The streams lie one present count apart, so in a section of any other
            // length every value would be put together from the wrong bytes.
            if (total_bytes != body.len) return error.CorruptPage;
        },
        else => {},
    }
}

/// Checks that a data page of `n` entries, started in `cursor` and not decoded
/// yet, begins `records` records: its entries at repetition level zero. The
/// levels are read through a copy, so the cursor still starts at its first entry.
fn checkRecords(ctx: Context, batch: *const ColumnChunk, cursor: *const Cursor, n: u64, records: u64) Error!void {
    const entries = std.math.cast(usize, n) orelse return error.CorruptPage;
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    var rep_copy = cursor.rep;
    const starts = countLevels(inner, &rep_copy, entries, ctx.column.max_repetition_level, 0) catch |err| return guard.map(err);
    if (starts != records) return error.CorruptPage;
}

/// Counts the entries of `levels` equal to `value`, reading them in steps. The
/// caller passes a copy, since the decoder advances.
fn countLevels(ctx: Context, levels: *Levels, n: usize, max_level: u16, value: u16) Error!usize {
    var total: usize = 0;
    var left = n;
    while (left > 0) {
        const m = @min(left, count_step);
        try ctx.scratch.levels.resize(ctx.scratch_allocator, m);
        const out = ctx.scratch.levels.items;
        try levels.decode(out, max_level);
        for (out) |level| total += @intFromBool(level == value);
        left -= m;
    }
    return total;
}

fn bitmapDecoder(levels: *Levels) ?*encodings.RleDecoder {
    return switch (levels.*) {
        .rle => |*decoder| decoder,
        else => null,
    };
}

fn record(batch: *ColumnChunk, n: usize, counts: Counts) Counts {
    batch.null_entries += n - counts.present;
    batch.null_slots += counts.slots - counts.present;
    return counts;
}

/// Drops the bitmap bytes past the value slots, so the batch ends at its last slot,
/// and clears the bits of the last byte past the last slot.
fn trim(batch: *ColumnChunk) void {
    const bitmap_len = (batch.value_count + 7) / 8;
    if (batch.validity_bits.items.len > bitmap_len) batch.validity_bits.shrinkRetainingCapacity(bitmap_len);
    if (batch.validity_bits.items.len == bitmap_len and batch.value_count % 8 != 0) {
        const keep: u16 = (@as(u16, 1) << @intCast(batch.value_count % 8)) - 1;
        batch.validity_bits.items[bitmap_len - 1] &= @truncate(keep);
    }
    if (batch.physical_type == .boolean and batch.value_bytes.items.len > bitmap_len) batch.value_bytes.shrinkRetainingCapacity(bitmap_len);
}

fn decodeEntriesInner(ctx: Context, batch: *ColumnChunk, cursor: *Cursor, n: usize, previous: ?u16) Error!void {
    if (batch.physical_type == .byte_array and batch.offsets.items.len == 0) try batch.offsets.append(ctx.allocator, 0);
    if (batch.dictionary and batch.dict_offsets.items.len == 0) try batch.dict_offsets.append(ctx.allocator, 0);
    const max_rep = ctx.column.max_repetition_level;
    if (max_rep > 0) {
        const out = try addSlice(ctx.allocator, &batch.rep_levels, n);
        try cursor.rep.decode(out, max_rep);
        batch.row_count += bits.countZeroLevels(out);
    } else {
        batch.row_count += n;
    }
    const step: Step = .{ .ctx = ctx, .batch = batch, .cursor = cursor };
    const counts = try levelStep(step, n);
    if (max_rep > 0 and !reader_mod.levelsFormLists(ctx.column.list_definition_levels, batch.rep_levels.items[batch.len..], batch.def_levels.items[batch.len..], previous)) return error.CorruptPage;
    if (cursor.window != null) try reachValues(step, counts.present);
    if (!try lendValues(step, counts)) try valueStep(step, counts);
    cursor.left -= n;
    cursor.present_done += counts.present;
    batch.len += n;
    batch.value_count += counts.slots;
    trim(batch);
}

fn expandDense(region: []u8, width: usize, present: usize, slots: usize, valid: BitRange) void {
    var dense = present;
    var i = slots;
    while (i > 0) {
        i -= 1;
        const dest = region[i * width ..][0..width];
        if (valid.get(i)) {
            dense -= 1;
            std.mem.copyBackwards(u8, dest, region[dense * width ..][0..width]);
        } else {
            @memset(dest, 0);
        }
    }
}

/// The decoder of the dictionary indices of the page in `step`, started on
/// first use. Its first byte is the index bit width.
fn indexDecoder(step: Step) Error!*encodings.RleDecoder {
    const cursor = step.cursor;
    if (cursor.indices == null) {
        const body = cursor.body;
        if (body.len == 0) return error.CorruptPage;
        cursor.indices = try encodings.RleDecoder.init(body[1..], body[0]);
    }
    return &cursor.indices.?;
}

fn dictionaryIndices(step: Step, present: usize) Error![]const u32 {
    const ctx = step.ctx;
    if (present == 0) return ctx.scratch.indices.items[0..0];
    if (ctx.scratch.dict_count == 0) return error.CorruptPage;
    const decoder = try indexDecoder(step);
    try ctx.scratch.indices.resize(ctx.scratch_allocator, present);
    const indices = ctx.scratch.indices.items;
    try decoder.decode(u32, indices);
    return indices;
}

/// Appends the next `ends.len` byte arrays of a page with DELTA_LENGTH_BYTE_ARRAY to `bytes`
/// and writes their end offsets, absolute in `bytes`, to `ends`. The page has the values one
/// behind the other, as `bytes` does.
fn deltaLengthArrays(step: Step, bytes: *std.ArrayList(u8), ends: []u32) Error!void {
    const cursor = step.cursor;
    try cursor.lengths.next(i32, signed(ends));
    const rest = cursor.body[cursor.data_pos..];
    const start = bytes.items.len;
    var total: usize = 0;
    var lengths: u32 = 0;
    for (ends) |*end| {
        lengths |= end.*;
        total += end.*;
        end.* = @truncate(start + total);
    }
    // A length over the largest i32 was negative.
    if (lengths > std.math.maxInt(i32) or total > rest.len or start + total > std.math.maxInt(u32)) return error.CorruptPage;
    @memcpy(try addSlice(step.ctx.allocator, bytes, total), rest[0..total]);
    cursor.data_pos += total;
}

/// `deltaLengthArrays` for DELTA_BYTE_ARRAY, where each value shares a prefix with the value
/// before it, which for the first value of a step is the last value of the previous step.
fn deltaArrays(step: Step, bytes: *std.ArrayList(u8), ends: []u32) Error!void {
    if (ends.len == 0) return;
    const ctx = step.ctx;
    const cursor = step.cursor;
    const previous = &ctx.scratch.previous;
    try ctx.scratch.indices.resize(ctx.scratch_allocator, ends.len);
    const prefixes = ctx.scratch.indices.items;
    try cursor.prefixes.next(i32, signed(prefixes));
    try cursor.lengths.next(i32, signed(ends));
    const rest = cursor.body[cursor.data_pos..];
    const start = bytes.items.len;
    // What the values take is known before the first is copied, so `bytes` grows once.
    var total: usize = 0;
    var stored: usize = 0;
    var length = previous.items.len;
    for (prefixes, ends) |prefix, suffix| {
        if (prefix > length or suffix > std.math.maxInt(i32)) return error.CorruptPage;
        length = @as(usize, prefix) + suffix;
        stored += suffix;
        total += length;
    }
    if (stored > rest.len or start + total > std.math.maxInt(u32)) return error.CorruptPage;
    const region = try addSlice(ctx.allocator, bytes, total);
    var value: []const u8 = previous.items;
    var at: usize = 0;
    var from: usize = 0;
    for (prefixes, ends) |prefix, *end| {
        const suffix: usize = end.*;
        const next = region[at..][0 .. prefix + suffix];
        encodings.copyBytes(next[0..prefix], value[0..prefix]);
        encodings.copyBytes(next[prefix..], rest[from..][0..suffix]);
        value = next;
        from += suffix;
        at += next.len;
        end.* = @intCast(start + at);
    }
    cursor.data_pos += stored;
    previous.clearRetainingCapacity();
    try previous.appendSlice(ctx.scratch_allocator, value);
}

fn signed(values: []u32) []i32 {
    return @as([*]i32, @ptrCast(values.ptr))[0..values.len];
}

/// Decodes the level sections of the next `n` entries and returns their counts.
/// Null slots are recorded in the batch's validity bits.
fn levelStep(step: Step, n: usize) Error!Counts {
    const ctx = step.ctx;
    const batch = step.batch;
    const column = ctx.column;
    const max_def = column.max_definition_level;
    if (max_def == 0) return .{ .present = n, .slots = n };
    const keep = max_def > 1 or column.max_repetition_level > 0;
    const spaced = batch.layout == .spaced;
    if (!keep) {
        if (bitmapDecoder(&step.cursor.def)) |decoder| {
            var target: []u8 = undefined;
            var start: usize = 0;
            if (spaced) {
                try growBitmap(ctx.allocator, &batch.validity_bits, batch.value_count + n);
                target = batch.validity_bits.items;
                start = batch.value_count;
            } else {
                try ctx.scratch.bitmap.resize(ctx.scratch_allocator, n / 8 + 1);
                target = ctx.scratch.bitmap.items;
            }
            const present = try encodings.decodeBitsFrom(decoder, target, start, n);
            return record(batch, n, .{ .present = present, .slots = if (spaced) n else present });
        }
    }
    const out: []u16 = if (keep) try addSlice(ctx.allocator, &batch.def_levels, n) else blk: {
        try ctx.scratch.levels.resize(ctx.scratch_allocator, n);
        break :blk ctx.scratch.levels.items;
    };
    try step.cursor.def.decode(out, max_def);
    // No level is above the maximum: the decoder refuses it.
    const present = bits.countAtLeast(out, max_def);
    if (!spaced) return record(batch, n, .{ .present = present, .slots = present });
    // A slot exists for every entry at or below the innermost repeated node;
    // a flat column's element level is 0, so every entry is one.
    const element_def = batch.element_definition_level;
    const slots = bits.countAtLeast(out, element_def);
    try growBitmap(ctx.allocator, &batch.validity_bits, batch.value_count + slots);
    var slot = batch.value_count;
    var at: usize = 0;
    while (at < out.len) : (at += bits.level_block) {
        const part = out[at..@min(at + bits.level_block, out.len)];
        const kept = bits.atLeast(part, element_def);
        const count = @popCount(kept);
        bits.store(batch.validity_bits.items, slot, bits.pack(bits.atLeast(part, max_def), kept), count);
        slot += count;
    }
    return record(batch, n, .{ .present = present, .slots = slots });
}

/// Points the batch at the step's values in the page body instead of copying
/// them, when `Options.borrow_values` allows it, the page is PLAIN and fixed
/// width, every entry holds a value, and the batch is empty. Returns whether it
/// did. Values a batch borrowed are copied into `value_bytes` before a step
/// appends more, so one buffer holds them all. Kept apart from `valueStep`, whose
/// copy and expansion loops are unchanged by it.
noinline fn lendValues(step: Step, counts: Counts) Error!bool {
    const batch = step.batch;
    const cursor = step.cursor;
    try keepLent(step);
    if (!step.ctx.options.borrow_values or cursor.encoding != .plain or counts.slots != counts.present or batch.value_count != 0) return false;
    const width = batch.physical_type.fixedWidth(batch.type_length) orelse return false;
    const len = std.math.mul(usize, counts.present, width) catch return error.CorruptPage;
    if (len > cursor.body.len - cursor.pos) return error.CorruptPage;
    batch.borrowed_values = cursor.body[cursor.pos..][0..len];
    cursor.pos += len;
    return true;
}

/// Copies the values that the batch was lent into it, before others join them or the page's
/// bytes change place.
fn keepLent(step: Step) Error!void {
    const borrowed = step.batch.borrowed_values orelse return;
    try step.batch.value_bytes.appendSlice(step.ctx.allocator, borrowed);
    step.batch.borrowed_values = null;
}

fn valueStep(step: Step, counts: Counts) Error!void {
    const slot_base = step.batch.value_count;
    const validity: ?BitRange = if (counts.slots == counts.present) null else .{ .bits = step.batch.validity_bits.items, .start = slot_base, .len = counts.slots };
    switch (step.batch.physical_type) {
        .boolean => try booleanStep(step, slot_base, counts, validity),
        .byte_array => try byteArrayStep(step, slot_base, counts, validity),
        else => try fixedStep(step, counts, validity),
    }
}

fn booleanStep(step: Step, slot_base: usize, counts: Counts, validity: ?BitRange) Error!void {
    const batch = step.batch;
    const cursor = step.cursor;
    const present = counts.present;
    const bitmap_len = (slot_base + counts.slots + 7) / 8;
    if (bitmap_len > batch.value_bytes.items.len) {
        const grown = try addSlice(step.ctx.allocator, &batch.value_bytes, bitmap_len - batch.value_bytes.items.len);
        bits.fillBytes(grown, 0);
    }
    const values_bits = batch.value_bytes.items;
    switch (cursor.encoding) {
        .plain => {
            if (present > cursor.body.len * 8 - cursor.pos) return error.CorruptPage;
            bits.copy(values_bits, slot_base, cursor.body, cursor.pos, present);
            cursor.pos += present;
        },
        .rle => {
            const decoder = if (cursor.indices) |*value| value else return error.CorruptPage;
            try step.ctx.scratch.indices.resize(step.ctx.scratch_allocator, present);
            const indices = step.ctx.scratch.indices.items;
            try decoder.decode(u32, indices);
            for (indices, 0..) |value, i| bits.set(values_bits, slot_base + i, value & 1 == 1);
        },
        else => return error.UnsupportedEncoding,
    }
    if (validity) |range| expandBits(values_bits, slot_base, counts.slots, present, range);
}

/// Dictionary form of a flat BYTE_ARRAY step. Each present value becomes an
/// index into the window's dictionary, which holds the entries in first-use
/// order. A dictionary-encoded value maps its chunk entry to a window entry the
/// first time it is used. A PLAIN or delta value adds its own entry, with no
/// deduplication. Slots take the indices, and the cumulative plain byte length
/// of the slots, which is what the output charge counts.
fn dictionaryStep(step: Step, slot_base: usize, counts: Counts, validity: ?BitRange) Error!void {
    const ctx = step.ctx;
    const batch = step.batch;
    const cursor = step.cursor;
    const slots = counts.slots;
    const present = counts.present;
    // The indices of the present values are written first, then spread over the slots.
    const index_region = try addSlice(ctx.allocator, &batch.value_bytes, slots * @sizeOf(u32));
    const dense = @as([*]u32, @ptrCast(@alignCast(index_region.ptr)))[0..present];
    const first_entry = batch.dict_offsets.items.len - 1;
    // Window indices are stored as u32, so the window's dictionary must stay within them.
    if (first_entry + present > std.math.maxInt(u32)) return error.DictionaryTooLarge;
    switch (cursor.encoding) {
        .plain_dictionary, .rle_dictionary => if (present > 0) {
            if (ctx.scratch.dict_count == 0) return error.CorruptPage;
            const decoder = try indexDecoder(step);
            try decoder.decode(u32, dense);
            try mapChunkIndices(step, dense);
        },
        .plain => {
            const ends = try addSlice(ctx.allocator, &batch.dict_offsets, present);
            try plainArrays(step, ends, &batch.bytes);
            for (dense, 0..) |*index, k| index.* = @intCast(first_entry + k);
        },
        .delta_length_byte_array, .delta_byte_array => {
            const ends = try addSlice(ctx.allocator, &batch.dict_offsets, present);
            if (cursor.encoding == .delta_byte_array) try deltaArrays(step, &batch.bytes, ends) else try deltaLengthArrays(step, &batch.bytes, ends);
            for (dense, 0..) |*index, k| index.* = @intCast(first_entry + k);
        },
        else => return error.UnsupportedEncoding,
    }
    // Cumulative output charge of the present values, then of every slot: the
    // plain byte length, and the 4-byte index that every slot holds.
    const previous_end = batch.offsets.items[slot_base];
    const ends = try addSlice(ctx.allocator, &batch.offsets, slots);
    var total: usize = previous_end;
    for (dense, ends[0..present]) |index, *end| {
        const entry = batch.dict_offsets.items[index + 1] - batch.dict_offsets.items[index];
        total += entry;
        if (total > std.math.maxInt(u32)) return error.CorruptPage;
        end.* = @intCast(total);
    }
    if (validity) |range| {
        expandDense(index_region, @sizeOf(u32), present, slots, range);
        expandEnds(ends, present, previous_end, range);
    }
    for (ends, 1..) |*end, count| {
        const charged = @as(usize, end.*) + @sizeOf(u32) * count;
        if (charged > std.math.maxInt(u32)) return error.CorruptPage;
        end.* = @intCast(charged);
    }
}

/// Maps the chunk dictionary indices in `dense` to indices of the window's
/// dictionary, in place. An entry that the window does not hold yet is appended to it.
fn mapChunkIndices(step: Step, dense: []u32) Error!void {
    const ctx = step.ctx;
    const batch = step.batch;
    const scratch = ctx.scratch;
    const count = scratch.dict_count;
    const generation = scratch.dict_generation;
    const map = scratch.dict_map.items;
    for (dense) |*index| {
        if (index.* >= count) return error.CorruptPage;
        const slot = &map[index.*];
        if (slot.stamp != generation) {
            const window_index: u32 = @intCast(batch.dict_offsets.items.len - 1);
            try appendDictionaryEntry(ctx.allocator, batch, scratch.dict_values.items, scratch.dict_ends.items, index.*);
            slot.* = .{ .index = window_index, .stamp = generation };
        }
        index.* = slot.index;
    }
}

/// Appends chunk dictionary entry `index` to the window dictionary of `batch`.
fn appendDictionaryEntry(allocator: std.mem.Allocator, batch: *ColumnChunk, values: []const u8, ends: []const u32, index: u32) Error!void {
    const start: usize = if (index == 0) 0 else ends[index - 1];
    const value = values[start..ends[index]];
    if (batch.bytes.items.len + value.len > std.math.maxInt(u32)) return error.CorruptPage;
    try batch.bytes.appendSlice(allocator, value);
    try batch.dict_offsets.append(allocator, @intCast(batch.bytes.items.len));
}

fn byteArrayStep(step: Step, slot_base: usize, counts: Counts, validity: ?BitRange) Error!void {
    if (step.batch.dictionary) return dictionaryStep(step, slot_base, counts, validity);
    const ctx = step.ctx;
    const batch = step.batch;
    const cursor = step.cursor;
    const slots = counts.slots;
    const present = counts.present;
    const previous_end = batch.offsets.items[slot_base];
    const ends = try addSlice(ctx.allocator, &batch.offsets, slots);
    const dense_ends = ends[0..present];
    switch (cursor.encoding) {
        .plain => try plainArrays(step, dense_ends, &batch.bytes),
        .delta_length_byte_array => try deltaLengthArrays(step, &batch.bytes, dense_ends),
        .delta_byte_array => try deltaArrays(step, &batch.bytes, dense_ends),
        .plain_dictionary, .rle_dictionary => if (present > 0) {
            if (ctx.scratch.dict_count == 0) return error.CorruptPage;
            const decoder = try indexDecoder(step);
            // The windowed gather reads up to `encodings.copy_window` bytes past an entry's
            // start, so it takes the dictionary's spare capacity as well.
            try ctx.scratch.dict_values.ensureUnusedCapacity(ctx.scratch_allocator, encodings.copy_window);
            try encodings.gatherByteArrays(ctx.allocator, ctx.scratch.dict_ends.items, ctx.scratch.dict_values.allocatedSlice(), decoder, dense_ends, &batch.bytes);
        },
        else => return error.UnsupportedEncoding,
    }
    if (validity) |range| expandEnds(ends, present, previous_end, range);
}

fn fixedStep(step: Step, counts: Counts, validity: ?BitRange) Error!void {
    const ctx = step.ctx;
    const batch = step.batch;
    const cursor = step.cursor;
    const slots = counts.slots;
    const present = counts.present;
    const width = try valueWidth(batch);
    const region = try addSlice(ctx.allocator, &batch.value_bytes, slots * width);
    switch (cursor.encoding) {
        .plain => {
            const len = std.math.mul(usize, present, width) catch return error.CorruptPage;
            if (len > cursor.body.len - cursor.pos) return error.CorruptPage;
            scatterFixed(width, region, cursor.body[cursor.pos..][0..len], validity);
            cursor.pos += len;
        },
        .delta_binary_packed => {
            switch (batch.physical_type) {
                // A step with no present values may have an empty region with no allocation behind it, so the cast is skipped.
                .int32 => if (present > 0) try cursor.values.next(i32, @as([*]i32, @ptrCast(@alignCast(region.ptr)))[0..present]),
                .int64 => if (present > 0) try cursor.values.next(i64, @as([*]i64, @ptrCast(@alignCast(region.ptr)))[0..present]),
                else => return error.UnsupportedEncoding,
            }
            if (validity) |valid| expandDense(region, width, present, slots, valid);
        },
        .byte_stream_split => {
            const base = cursor.present_done;
            const total = cursor.present_total;
            switch (width) {
                4 => splitStreams(4, region, cursor.body, total, base, present, validity),
                8 => splitStreams(8, region, cursor.body, total, base, present, validity),
                else => splitStreamsAny(width, region, cursor.body, total, base, present, validity),
            }
        },
        .plain_dictionary, .rle_dictionary => try gatherDictionary(step, region, width, present, validity),
        .delta_byte_array => {
            if (batch.physical_type != .fixed_len_byte_array) return error.UnsupportedEncoding;
            const temp = &ctx.scratch.temp_bytes;
            temp.clearRetainingCapacity();
            try ctx.scratch.temp_ends.resize(ctx.scratch_allocator, present);
            try deltaArrays(step, temp, ctx.scratch.temp_ends.items);
            const ends = ctx.scratch.temp_ends.items;
            var dense: usize = 0;
            for (0..slots) |i| {
                const dest = region[i * width ..][0..width];
                if (validity == null or validity.?.get(i)) {
                    const start: usize = if (dense == 0) 0 else ends[dense - 1];
                    const end = ends[dense];
                    if (end - start != width) return error.CorruptPage;
                    @memcpy(dest, temp.items[start..end]);
                    dense += 1;
                } else {
                    @memset(dest, 0);
                }
            }
        },
        else => return error.UnsupportedEncoding,
    }
}

/// The budgeted allocators of one call. A call takes its context from `enter`
/// and must keep this guard at the same address while it runs.
const Guard = struct {
    budget: memory.Budget = .{ .used = 0, .limit = 0 },
    output: memory.BudgetAllocator = undefined,
    work: memory.BudgetAllocator = undefined,

    fn enter(guard: *Guard, ctx: Context, batch: *const ColumnChunk) Error!Context {
        const used = retainedBytes(batch, ctx.scratch);
        if (used > ctx.options.max_decode_bytes) return error.DecodeTooLarge;
        guard.budget = .{ .used = @intCast(used), .limit = ctx.options.max_decode_bytes };
        guard.output = .{ .backing = ctx.allocator, .budget = &guard.budget };
        guard.work = .{ .backing = ctx.scratch_allocator, .budget = &guard.budget };
        var inner = ctx;
        inner.allocator = guard.output.allocator();
        inner.scratch_allocator = guard.work.allocator();
        return inner;
    }

    fn map(guard: *const Guard, err: Error) Error {
        return if (err == error.OutOfMemory and guard.budget.denied) error.DecodeTooLarge else err;
    }
};

/// Appends `count` elements to `list` and returns them. When the list must
/// grow, it grows to a little over what it needs, an eighth more, where
/// `addManyAsSlice` adds a half. A window keeps its capacity from batch to
/// batch, so that slack would stay in memory for the life of the stream.
fn addSlice(allocator: std.mem.Allocator, list: anytype, count: usize) Error![]std.meta.Elem(@TypeOf(list.items)) {
    const needed = list.items.len + count;
    if (needed > list.capacity) try list.ensureTotalCapacityPrecise(allocator, needed + needed / 8);
    return list.addManyAsSliceAssumeCapacity(count);
}

/// Grows `bitmap` to cover `len` bits. The new bytes are not zeroed: the
/// caller writes every bit of the range it adds, and `trim` clears the bits
/// past the last slot.
fn growBitmap(allocator: std.mem.Allocator, bitmap: anytype, len: usize) Error!void {
    const bytes = (len + 7) / 8;
    if (bytes > bitmap.items.len) _ = try addSlice(allocator, bitmap, bytes - bitmap.items.len);
}

/// Gathers the dictionary entries of the next `present` values into the slots
/// of `region`, which holds one slot of `width` bytes per value slot.
fn gatherDictionary(step: Step, region: []u8, width: usize, present: usize, validity: ?BitRange) Error!void {
    const ctx = step.ctx;
    if (present == 0) return bits.fillBytes(region, 0);
    if (ctx.scratch.dict_count == 0) return error.CorruptPage;
    // The gathers read up to `encodings.copy_window` bytes past an entry's start, so they take the spare capacity too.
    try ctx.scratch.dict_values.ensureUnusedCapacity(ctx.scratch_allocator, encodings.copy_window);
    const dict = ctx.scratch.dict_values.allocatedSlice();
    const count = ctx.scratch.dict_count;
    switch (width) {
        4 => try gatherFixed(4, step, region, dict, count, present, validity),
        7 => try gatherFixed(7, step, region, dict, count, present, validity),
        8 => try gatherFixed(8, step, region, dict, count, present, validity),
        12 => try gatherFixed(12, step, region, dict, count, present, validity),
        else => {
            const indices = try dictionaryIndices(step, present);
            if (encodings.maxIndex(indices) >= count) return error.CorruptPage;
            var k: usize = 0;
            const slots = region.len / width;
            for (0..slots) |i| {
                const slot = region[i * width ..][0..width];
                const valid = if (validity) |range| range.get(i) else true;
                if (valid) {
                    @memcpy(slot, dict[indices[k] * width ..][0..width]);
                    k += 1;
                } else {
                    @memset(slot, 0);
                }
            }
        },
    }
}

/// Gathers fixed-width dictionary entries, dispatching a column without
/// nulls to `gatherDense`.
fn gatherFixed(comptime width: usize, step: Step, region: []u8, dict: []const u8, count: usize, present: usize, validity: ?BitRange) Error!void {
    const decoder = try indexDecoder(step);
    if (validity == null) return gatherDense(width, region, dict, count, decoder, present);
    return gatherChunks(width, region, dict, count, decoder, present, validity);
}

fn checkLevels(levels: []const u16, max_level: u16) Error!void {
    const lanes = 32;
    var highest: @Vector(lanes, u16) = @splat(0);
    var i: usize = 0;
    while (i + lanes <= levels.len) : (i += lanes) highest = @max(highest, @as(@Vector(lanes, u16), levels[i..][0..lanes].*));
    var most = @reduce(.Max, highest);
    for (levels[i..]) |level| most = @max(most, level);
    if (most > max_level) return error.CorruptPage;
}

fn decodeDictionaryByteArrays(allocator: std.mem.Allocator, body: []const u8, scratch: *Scratch) Error!void {
    const ends = scratch.dict_ends.items;
    // The copy is sized to the entries, which are smaller than the page body.
    var total: usize = 0;
    var scan: usize = 0;
    for (ends) |_| {
        if (body.len - scan < 4) return error.CorruptPage;
        const len = std.mem.readInt(u32, body[scan..][0..4], .little);
        scan += 4;
        if (len > body.len - scan) return error.CorruptPage;
        total += len;
        scan += len;
    }
    try takeRoom(allocator, &scratch.dict_values, total + encodings.copy_window);
    var pos: usize = 0;
    for (ends) |*end| {
        if (body.len - pos < 4) return error.CorruptPage;
        const len = std.mem.readInt(u32, body[pos..][0..4], .little);
        pos += 4;
        if (len > body.len - pos) return error.CorruptPage;
        scratch.dict_values.appendSliceAssumeCapacity(body[pos..][0..len]);
        pos += len;
        end.* = @intCast(scratch.dict_values.items.len);
    }
}

/// Moves the entries of a PLAIN byte-array dictionary in `buffer` to its front,
/// without their length prefixes, and writes each entry's end offset to `ends`.
/// Returns the length of the entries. Each entry lands at or before the position
/// it was read from, and every prefix is read before anything is written over it.
fn compactByteArrays(buffer: []u8, ends: []u32) Error!usize {
    var pos: usize = 0;
    var write: usize = 0;
    for (ends) |*end| {
        if (buffer.len - pos < 4) return error.CorruptPage;
        const len = std.mem.readInt(u32, buffer[pos..][0..4], .little);
        pos += 4;
        if (len > buffer.len - pos) return error.CorruptPage;
        @memmove(buffer[write..][0..len], buffer[pos..][0..len]);
        write += len;
        pos += len;
        end.* = @intCast(write);
    }
    return write;
}

// Dictionary output: the window holds indices and a dictionary of the entries
// its values use. The pages below are a dictionary "ab", "", "cde"; an
// RLE_DICTIONARY page of four rows with a null in the third; and a PLAIN page
// of "x" and "yz" that falls back in the same chunk.

// --- Kernels ---

/// Indices decoded per call of the index decoder. The gather reads them from a
/// stack buffer of this size, so no array of the step's indices is built.
const index_block = encodings.index_block;

const BitRange = struct {
    bits: []const u8,
    start: usize,
    len: usize,

    pub fn get(range: BitRange, i: usize) bool {
        return bits.get(range.bits, range.start + i);
    }
};

fn lowMask(len: usize) u64 {
    return if (len >= 64) std.math.maxInt(u64) else (@as(u64, 1) << @intCast(len)) - 1;
}

/// Writes BYTE_STREAM_SPLIT values into the slots of `region`. Lane `b` of
/// the page is the `total` bytes at `b * total`, and this step's present values
/// start at `base` within each lane. A null slot takes zero bytes.
fn splitStreams(comptime width: usize, region: []u8, body: []const u8, total: usize, base: usize, present: usize, validity: ?BitRange) void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    const range = validity orelse return joinLanes(width, out[0..present], body, total, base);
    var dense: [64]Slot = undefined;
    var at = base;
    var i: usize = 0;
    while (i < out.len) : (i += 64) {
        const slots = out[i..][0..@min(64, out.len - i)];
        const word = bits.load64(range.bits, range.start + i) & lowMask(slots.len);
        const count = @popCount(word);
        if (count == slots.len) {
            joinLanes(width, slots, body, total, at);
        } else {
            joinLanes(width, dense[0..count], body, total, at);
            scatterWord(width, slots, dense[0..count], word);
        }
        at += count;
    }
    std.debug.assert(at == base + present);
}

/// Puts the bytes of each value together, which lie at `at` and after in the lanes.
fn joinLanes(comptime width: usize, out: [][width]u8, body: []const u8, total: usize, at: usize) void {
    const block = 16;
    var i: usize = 0;
    if (width == 2 or width == 4 or width == 8) while (i + block <= out.len) : (i += block) {
        const Lane = @Vector(block, u8);
        var lanes: [width]Lane = undefined;
        // Loaded and stored as vectors. Of arrays the compiler makes moves of single bytes.
        inline for (&lanes, 0..) |*lane, b| lane.* = bits.loadAs(Lane, body[b * total + at + i ..][0..block]);
        // Zipping each lane with the one half of all lanes away, as often as the width can be
        // halved, leaves the bytes of the values in their order.
        inline for (0..comptime std.math.log2(width)) |_| {
            const before = lanes;
            inline for (0..width / 2) |b| {
                lanes[2 * b] = @shuffle(u8, before[b], before[b + width / 2], zipped(0));
                lanes[2 * b + 1] = @shuffle(u8, before[b], before[b + width / 2], zipped(block / 2));
            }
        }
        inline for (lanes, 0..) |lane, b| bits.storeAs(Lane, std.mem.sliceAsBytes(out[i..][0..block])[b * block ..][0..block], lane);
    };
    for (0..width) |b| {
        const lane = body[b * total + at ..][0..out.len];
        for (out[i..], lane[i..]) |*slot, byte| slot[b] = byte;
    }
}

/// The places that zip eight bytes from `first` on of two vectors: one of each in turn.
fn zipped(comptime first: i32) [16]i32 {
    var places: [16]i32 = undefined;
    for (0..8) |k| {
        places[2 * k] = first + k;
        places[2 * k + 1] = ~(first + @as(i32, k));
    }
    return places;
}

/// `splitStreams` for any width, one slot at a time. Kept as the reference
/// for the fixed-width forms.
fn splitStreamsAny(width: usize, region: []u8, body: []const u8, total: usize, base: usize, present: usize, validity: ?BitRange) void {
    var dense: usize = 0;
    for (0..region.len / width) |i| {
        const slot = region[i * width ..][0..width];
        if (validity == null or validity.?.get(i)) {
            for (slot, 0..) |*byte, lane| byte.* = body[lane * total + base + dense];
            dense += 1;
        } else {
            @memset(slot, 0);
        }
    }
    std.debug.assert(dense == present);
}

/// Copies `dense`, the present values of a `width`-byte type in order, into
/// their slots of `region`, and zeroes the slots that `validity` marks null.
/// Without `validity` every slot is present and `region` takes `dense` as is.
fn scatterFixed(width: usize, region: []u8, dense: []const u8, validity: ?BitRange) void {
    const range = validity orelse return @memcpy(region, dense);
    switch (width) {
        4 => scatterWidth(4, region, dense, range),
        8 => scatterWidth(8, region, dense, range),
        12 => scatterWidth(12, region, dense, range),
        else => scatterAny(width, region, dense, range),
    }
}

fn scatterWidth(comptime width: usize, region: []u8, dense: []const u8, validity: BitRange) void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    const in: []const Slot = @as([*]const Slot, @ptrCast(dense.ptr))[0 .. dense.len / width];
    var k: usize = 0;
    var i: usize = 0;
    while (i < out.len) : (i += 64) {
        const slots = out[i..][0..@min(64, out.len - i)];
        const word = bits.load64(validity.bits, validity.start + i) & lowMask(slots.len);
        const count = @popCount(word);
        if (count == slots.len) @memcpy(slots, in[k..][0..count]) else scatterWord(width, slots, in[k..][0..count], word);
        k += count;
    }
}

/// Writes the values of `dense` to the slots that `word` marks, bit `i` for slot `i`, and zeroes
/// the others. Every slot reads a value, and a null one keeps none of its bytes, so that nothing
/// depends on where the nulls are.
fn scatterWord(comptime width: usize, slots: [][width]u8, dense: []const [width]u8, word: u64) void {
    if (dense.len == 0) return bits.fillBytes(std.mem.sliceAsBytes(slots), 0);
    var k: usize = 0;
    var w = word;
    for (slots) |*slot| {
        const bit: u8 = @truncate(w & 1);
        slot.* = masked(width, dense[@min(k, dense.len - 1)], bit);
        k += bit;
        w >>= 1;
    }
}

/// `entry` if `bit` is 1, and zeros if it is 0. A value that fills a register is masked as a number.
inline fn masked(comptime width: usize, entry: [width]u8, bit: u8) [width]u8 {
    if (width == 4 or width == 8) {
        const Word = @Int(.unsigned, width * 8);
        return @bitCast(@as(Word, @bitCast(entry)) & (@as(Word, 0) -% bit));
    }
    return @as(@Vector(width, u8), entry) & @as(@Vector(width, u8), @splat(@as(u8, 0) -% bit));
}

fn scatterAny(width: usize, region: []u8, dense: []const u8, validity: BitRange) void {
    var k: usize = 0;
    for (0..validity.len) |i| {
        const slot = region[i * width ..][0..width];
        if (validity.get(i)) {
            @memcpy(slot, dense[k * width ..][0..width]);
            k += 1;
        } else {
            @memset(slot, 0);
        }
    }
}

/// Gathers the dictionary entries of `width` bytes for `present` indices into
/// the slots of `region`, one validity word (64 slots) at a time.
fn gatherChunks(comptime width: usize, region: []u8, dict: []const u8, dict_count: usize, decoder: *encodings.RleDecoder, present: usize, validity: ?BitRange) Error!void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    const entries: [*]const Slot = @ptrCast(dict.ptr);
    // Decoded indices are buf[pos..have]. Every index stored in `buf` was
    // checked against `dict_count`. The slot at `have` is kept at zero, so the
    // branch-free gather below may read it; no other slot is read before it is
    // written, so the buffer is not zeroed on each call.
    var buf: [index_block + 1]u32 = undefined;
    var pos: usize = 0;
    var have: usize = 0;
    buf[have] = 0;
    var undecoded = present;
    var i: usize = 0;
    while (i < out.len) {
        const take = @min(64, out.len - i);
        const full = lowMask(take);
        const mask = if (validity) |range| bits.load64(range.bits, range.start + i) & full else full;
        const n: usize = @popCount(mask);
        if (have - pos < n) {
            // Keep the indices left over, and decode a block after them.
            std.mem.copyForwards(u32, buf[0 .. have - pos], buf[pos..have]);
            have -= pos;
            pos = 0;
            const block = @min(index_block - have, undecoded);
            try decoder.decode(u32, buf[have..][0..block]);
            if (encodings.maxIndex(buf[have..][0..block]) >= dict_count) return error.CorruptPage;
            have += block;
            buf[have] = 0;
            undecoded -= block;
            if (have < n) return error.CorruptPage;
        }
        const chunk = out[i..][0..take];
        if (mask == full) {
            for (chunk, buf[pos..][0..take]) |*slot, index| slot.* = entries[index];
        } else if (mask == 0) {
            bits.fillBytes(std.mem.sliceAsBytes(chunk), 0);
        } else {
            // Every slot reads an entry, as in `scatterWord`.
            var k: usize = pos;
            var w = mask;
            for (chunk) |*slot| {
                const bit: u8 = @truncate(w & 1);
                slot.* = masked(width, entries[buf[k]], bit);
                k += bit;
                w >>= 1;
            }
        }
        pos += n;
        i += take;
    }
}

/// Writes `entry` to every slot. Widths of 4 and 8 bytes store eight slots at
/// a time; the slots are not aligned to their width.
fn fillSlots(comptime width: usize, slots: [][width]u8, entry: [width]u8) void {
    const count = slots.len;
    var i: usize = 0;
    if (width == 4 or width == 8) {
        const Word = @Int(.unsigned, width * 8);
        const Lanes = @Vector(8, Word);
        const splat: Lanes = @splat(@bitCast(entry));
        const base: [*]u8 = @ptrCast(slots.ptr);
        while (i + 8 <= count) : (i += 8) {
            const lanes: *align(1) Lanes = @ptrCast(base + i * width);
            lanes.* = splat;
        }
    }
    while (i < count) : (i += 1) slots[i] = entry;
}

/// Gathers the dictionary entries of `width` bytes for the next `present`
/// indices into the slots of `region`, for a column without nulls. A run of
/// one repeated index checks its index once and fills its slots with one
/// entry; the other indices decode in blocks.
fn gatherDense(comptime width: usize, region: []u8, dict: []const u8, dict_count: usize, decoder: *encodings.RleDecoder, present: usize) Error!void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0..present];
    const entries: [*]const Slot = @ptrCast(dict.ptr);
    // A 7-byte entry is moved as one 8-byte word, which writes the first byte of the
    // next slot: that slot is written after it, so the byte is overwritten. The
    // column's last slot has no next slot, so it takes the exact 7-byte copy.
    const word_moves = width == 7 and dict.len > dict_count * width;
    var buf: [index_block]u32 = undefined;
    var i: usize = 0;
    while (i < present) {
        if (try decoder.takeRepeated(present - i)) |run| {
            if (run.value >= dict_count) return error.CorruptPage;
            fillSlots(width, out[i..][0..run.count], entries[run.value]);
            i += run.count;
        } else {
            const take = @min(index_block, present - i);
            try decoder.decode(u32, buf[0..take]);
            if (encodings.maxIndex(buf[0..take]) >= dict_count) return error.CorruptPage;
            const moves = if (word_moves) (if (i + take == present) take - 1 else take) else 0;
            for (buf[0..moves], i..) |index, slot| {
                const word = std.mem.readInt(u64, dict[@as(usize, index) * width ..][0..8], .little);
                std.mem.writeInt(u64, region[slot * width ..][0..8], word, .little);
            }
            for (out[i + moves ..][0 .. take - moves], buf[moves..take]) |*slot, index| slot.* = entries[index];
            i += take;
        }
    }
}

/// Moves dense byte-array end offsets to their slots. A null slot ends where
/// the previous slot ends, so every slot ends with the last value up to it.
fn expandEnds(ends: []u32, present: usize, previous_end: u32, validity: BitRange) void {
    var dense = present;
    var end = validity.len;
    while (end > 0) {
        const count = if (end % 64 == 0) 64 else end % 64;
        end -= count;
        const word = bits.load64(validity.bits, validity.start + end);
        var i = count;
        while (i > 0) {
            i -= 1;
            ends[end + i] = if (dense > 0) ends[dense - 1] else previous_end;
            dense -= @as(u1, @truncate(word >> @intCast(i)));
        }
    }
}

/// Moves dense boolean bits starting at bit `base` to their slots.
fn expandBits(values_bits: []u8, base: usize, slots: usize, present: usize, validity: BitRange) void {
    var dense = present;
    var end = slots;
    while (end > 0) {
        const count = @min(64, end);
        const start = end - count;
        const mask = bits.load64(validity.bits, validity.start + start) & lowMask(count);
        dense -= @popCount(mask);
        var input = bits.load64(values_bits, base + dense);
        var output: u64 = 0;
        if (mask == lowMask(count)) {
            output = input;
        } else {
            var remaining = mask;
            while (remaining != 0) {
                const position: u6 = @intCast(@ctz(remaining));
                output |= (input & 1) << position;
                input >>= 1;
                remaining &= remaining - 1;
            }
        }
        bits.store(values_bits, base + start, output, count);
        end = start;
    }
}

// --- Pages of a chunk ---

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

pub const ReadError = reader_mod.ReadError;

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
    scratch: Scratch = .{},
    cursor: Cursor = .{},
    batch: reader_mod.ColumnChunk = .{},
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
    layout: reader_mod.Layout = .spaced,
    /// Definition level of the last entry decoded from a repeated leaf's chunk, or
    /// null before the first. The next entry's levels are checked against it.
    last_definition: ?u16 = null,
    /// Lets a window of PLAIN fixed-width values borrow them from the page body
    /// (`Options.borrow_values`). Only a reader whose batch is emptied by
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
    pub fn seek(pages: *PageReader, limits: Limits, locations: []const metadata.PageLocation, rows: u64, row: u64, end: u64) ReadError!u64 {
        if (locations.len == 0 or row >= end or end > rows) return error.InvalidMetadata;
        pages.rewind();
        const first_offset: u64 = @intCast(locations[0].offset);
        const held = pages.held_dictionary;
        if (held != null and held.?.start == pages.start and held.?.data == first_offset) {
            pages.scratch.dict_count = held.?.count;
            pages.seen_dictionary = true;
        } else if (pages.start < first_offset) {
            // The locations are not installed yet, so these read the pages at the chunk start in order.
            setColumn(&pages.batch, pages.column, pages.layout);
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
    pub fn readWindow(pages: *PageReader, limits: Limits, max_entries: usize) ReadError!void {
        pages.batch.clear();
        _ = try pages.fill(limits, max_entries);
    }

    /// Appends up to `max_entries` entries of the chunk to the batch and
    /// returns how many. Returns 0 only when the chunk has no entries left.
    /// Entries already in the batch keep their positions.
    pub fn fill(pages: *PageReader, limits: Limits, max_entries: usize) ReadError!usize {
        setColumn(&pages.batch, pages.column, pages.layout);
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
        const most: usize = if (windowed) window_step else std.math.maxInt(usize);
        const n = @min(max_entries, pages.cursor.left, most);
        decodeEntries(ctx, &pages.batch, &pages.cursor, n, pages.last_definition) catch |err| return stored.failure orelse err;
        if (pages.column.max_repetition_level != 0) pages.last_definition = pages.batch.def_levels.getLastOrNull() orelse pages.last_definition;
        if (pages.cursor.left == 0) finishDataPage(ctx, &pages.batch, &pages.cursor) catch |err| return stored.failure orelse err;
        return n;
    }

    fn context(pages: *PageReader, limits: Limits) Context {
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
    fn readHeader(pages: *PageReader, limits: Limits) ReadError!metadata.PageHeader {
        const allocator = pages.reader.gpa;
        const limit: usize = @intCast(@min(pages.end - pages.pos, limits.max_header_bytes));
        var size: usize = @min(limit, 128);
        const parsed = while (true) {
            try pages.header_bytes.ensureTotalCapacityPrecise(allocator, size);
            pages.header_bytes.items.len = size;
            try pages.readAhead(limits, pages.header_bytes.items, pages.pos);
            const result = metadata.parsePageHeader(pages.header_bytes.items) catch |err| {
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
    fn checkTail(pages: *PageReader, limits: Limits) ReadError!void {
        if (pages.tail_checked or pages.locations.len > 0) return;
        pages.tail_checked = true;
        while (pages.pos < pages.declared) {
            const header = try pages.readHeader(limits);
            if (header.compressed_size > pages.end - pages.pos) return error.Truncated;
            try checkTrailingPage(header);
            pages.pos += header.compressed_size;
        }
    }

    /// Reads the next page of the chunk. A dictionary is decoded into the
    /// scratch; a data page starts the cursor, and its entries are decoded by `fill`.
    fn readPage(pages: *PageReader, limits: Limits) ReadError!void {
        const allocator = pages.reader.gpa;
        if (pages.pos == pages.end or pages.pos >= pages.declared) return error.Truncated;
        const header = try pages.readHeader(limits);
        if (header.compressed_size > limits.max_stored_page_bytes or header.uncompressed_size > pages.reader.options.max_uncompressed_page_bytes) return error.PageTooLarge;
        if (header.compressed_size > pages.end - pages.pos) return error.Truncated;
        var pieces: ?PieceReader = null;
        const windowed = !pages.dictionary and readsWindow(pages.compression, pages.column, header);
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
                if (pieces == null) try checkPage(ctx.options, header, payload);
                const decoded = decodeDictionary(ctx, &pages.batch, header, payload);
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
                const current: metadata.Page = .{ .header = header, .payload = payload, .offset = 0 };
                if (pieces == null and !(windowed and pages.reader.source == .file)) try checkPage(ctx.options, header, payload);
                const started = startDataPage(ctx, &pages.batch, &pages.cursor, current);
                if (pieces) |*source| try source.check(header);
                _ = started catch |err| return stored.failure orelse err;
                if (records) |expected| try checkRecords(pages.context(limits), &pages.batch, &pages.cursor, count, expected);
                pages.remaining -= count;
                if (count == 0) finishDataPage(ctx, &pages.batch, &pages.cursor) catch |err| return stored.failure orelse err;
            },
            .index_page => {},
            _ => return error.UnsupportedPage,
        }
        if (count > 0 and pages.remaining == 0) try pages.checkTail(limits);
    }

    /// Whether a page is read from its file while it is decompressed, so that its
    /// stored bytes are never held whole. A version 2 data page is not: its levels are
    /// stored before the compressed values, and the cursor reads them in place.
    fn inPieces(pages: *const PageReader, header: metadata.PageHeader) bool {
        if (!codec.readsPieces(pages.compression) or header.compressed_size <= piece_bytes) return false;
        return header.page_type == .data_page or header.page_type == .dictionary_page;
    }

    /// The buffer a stored page is read into. A dictionary page is copied out
    /// of its payload, and a compressed version 1 data page is decompressed
    /// from it, so once the call returns nothing refers to either payload; those
    /// pages use the shared buffer when the caller has one. Other pages keep
    /// their payload for the cursor, across calls, in the leaf's own buffer.
    fn payloadBuffer(pages: *PageReader, header: metadata.PageHeader, limits: Limits) *std.ArrayList(u8) {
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
const piece_bytes = 256 * 1024;

/// Reads the stored bytes of the page that a leaf decodes through a window.
const StoredReader = struct {
    pages: *PageReader,
    /// Where the bytes of a file go. The leaves of a stream share it.
    buffer: *std.ArrayList(u8),
    failure: ?reader_mod.ReadError = null,

    fn source(stored: *StoredReader) snappy.WindowSource {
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
    fn init(pages: *PageReader, header: metadata.PageHeader, buffer: []u8) PieceReader {
        const checked = pages.reader.options.verify_checksums and header.crc != null;
        return .{ .pages = pages, .buffer = buffer, .pos = pages.pos, .left = header.compressed_size, .crc = if (checked) codec.crc32_of_nothing else null };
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
        if (source.crc) |crc| source.crc = codec.updateCrc32(crc, new);
        source.held = unread + new.len;
        return source.buffer[0..source.held];
    }

    /// Called once the page was decoded, before its values or the decoder's error are
    /// used: a failed read and a wrong checksum explain either.
    fn check(source: *PieceReader, header: metadata.PageHeader) ReadError!void {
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
    layout: reader_mod.Layout,
    batch: *reader_mod.ColumnChunk,
) ReadError!void {
    var pages = try PageReader.init(reader, row_group, column_index);
    defer pages.deinit();
    pages.allocator = allocator;
    pages.layout = layout;
    std.mem.swap(Scratch, &pages.scratch, &reader.scratch);
    std.mem.swap(reader_mod.ColumnChunk, &pages.batch, batch);
    defer {
        std.mem.swap(reader_mod.ColumnChunk, &pages.batch, batch);
        std.mem.swap(Scratch, &pages.scratch, &reader.scratch);
    }
    pages.rewind();
    if (pages.total > std.math.maxInt(u32)) return error.ChunkTooLarge;
    switch (pages.column.physical_type) {
        .boolean, .int32, .int64, .int96, .float, .double, .byte_array, .fixed_len_byte_array => {},
        _ => return error.UnsupportedPhysicalType,
    }
    const limits = wholeLimits(reader);
    setColumn(&pages.batch, pages.column, layout);
    try reserveChunk(pages.context(limits), &pages.batch, @intCast(pages.total));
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

// --- Tests ---

test "[failure] - [dictionary page]: rejects impossible entry counts before allocating offsets" {
    // A dictionary page declares three PLAIN byte arrays and has an empty payload.
    const header: metadata.PageHeader = .{ .page_type = .dictionary_page, .uncompressed_size = 0, .compressed_size = 0, .dictionary = .{ .num_values = 3, .encoding = .plain } };
    var batch: ColumnChunk = .{};
    defer batch.deinit(std.testing.allocator);
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    const ctx: Context = .{
        .allocator = std.testing.allocator,
        .scratch_allocator = std.testing.failing_allocator,
        .scratch = &scratch,
        .column = .{ .node = 0, .path = &.{"x"}, .physical_type = .byte_array, .type_length = 0, .max_definition_level = 0, .max_repetition_level = 0, .element_definition_level = 0 },
        .compression = .uncompressed,
        .options = .{},
    };
    try std.testing.expectError(error.CorruptPage, decodeDictionary(ctx, &batch, header, &.{}));
}

test "[failure] - [encodings]: refuses ALP pages and Boolean dictionaries by name" {
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    var batch: ColumnChunk = .{};
    defer batch.deinit(std.testing.allocator);
    const ctx: Context = .{
        .allocator = std.testing.allocator,
        .scratch_allocator = std.testing.allocator,
        .scratch = &scratch,
        .column = .{ .node = 0, .path = &.{"b"}, .physical_type = .boolean, .type_length = 0, .max_definition_level = 0, .max_repetition_level = 0, .element_definition_level = 0 },
        .compression = .uncompressed,
        .options = .{},
    };
    // An ALP data page, then a RLE_DICTIONARY data page, of a BOOLEAN column.
    const alp: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 1, .compressed_size = 1, .data = .{ .num_values = 1, .encoding = .alp, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    const dictionary_data: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 1, .compressed_size = 1, .data = .{ .num_values = 1, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    var cursor: Cursor = .{};
    try std.testing.expectError(error.UnsupportedEncoding, startDataPage(ctx, &batch, &cursor, .{ .header = alp, .payload = &.{0}, .offset = 0 }));
    try std.testing.expectError(error.UnsupportedEncoding, startDataPage(ctx, &batch, &cursor, .{ .header = dictionary_data, .payload = &.{0}, .offset = 0 }));
    // A BOOLEAN dictionary page, in either dictionary encoding.
    for ([_]metadata.Encoding{ .plain, .plain_dictionary }) |encoding| {
        const page_header: metadata.PageHeader = .{ .page_type = .dictionary_page, .uncompressed_size = 1, .compressed_size = 1, .dictionary = .{ .num_values = 8, .encoding = encoding } };
        try std.testing.expectError(error.UnsupportedEncoding, decodeDictionary(ctx, &batch, page_header, &.{0}));
    }
}

test "[failure] - [compression]: rejects unavailable codecs before allocating page output" {
    // V1 data page: one required INT32, four uncompressed bytes, empty payload.
    const header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 4, .compressed_size = 0, .data = .{ .num_values = 1, .encoding = .plain, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    var batch: ColumnChunk = .{};
    defer batch.deinit(std.testing.allocator);
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    const ctx: Context = .{
        .allocator = std.testing.allocator,
        .scratch_allocator = std.testing.failing_allocator,
        .scratch = &scratch,
        .column = .{ .node = 0, .path = &.{"x"}, .physical_type = .int32, .type_length = 0, .max_definition_level = 0, .max_repetition_level = 0, .element_definition_level = 0 },
        .compression = .lzo,
        .options = .{},
    };
    var cursor: Cursor = .{};
    try std.testing.expectError(error.UnsupportedCompression, startDataPage(ctx, &batch, &cursor, .{ .header = header, .payload = &.{}, .offset = 0 }));
}

test "[unit] - [decode]: window growth keeps an eighth of slack" {
    var list: std.array_list.Aligned(u8, .@"16") = .empty;
    defer list.deinit(std.testing.allocator);
    _ = try addSlice(std.testing.allocator, &list, 625);
    try std.testing.expectEqual(@as(usize, 625 + 625 / 8), list.capacity);
    // A step that fits the reserved capacity does not reallocate.
    const before = list.items.ptr;
    _ = try addSlice(std.testing.allocator, &list, 78);
    try std.testing.expectEqual(before, list.items.ptr);
    try std.testing.expectEqual(@as(usize, 703), list.items.len);
}

test "[property] - [Boolean expansion]: preserves nullable values, tails, and surrounding bits" {
    // The oracle reads and writes bits on its own, so a defect in the bits
    // helpers cannot appear in both the reference and the result.
    const Oracle = struct {
        fn get(bytes: []const u8, i: usize) bool {
            return (bytes[i / 8] >> @intCast(i % 8)) & 1 == 1;
        }
        fn set(bytes: []u8, i: usize, value: bool) void {
            const mask = @as(u8, 1) << @intCast(i % 8);
            bytes[i / 8] = if (value) bytes[i / 8] | mask else bytes[i / 8] & ~mask;
        }
    };
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var output: [80]u8 = undefined;
    var validity: [80]u8 = undefined;
    for (0..1000) |_| {
        random.bytes(&output);
        random.bytes(&validity);
        var expected = output;
        const base = random.uintAtMost(usize, 31);
        const start = random.uintAtMost(usize, 31);
        const slots = random.uintAtMost(usize, 512);
        var present: usize = 0;
        for (0..slots) |i| {
            const valid = Oracle.get(&validity, start + i);
            const value = valid and random.boolean();
            Oracle.set(&expected, base + i, value);
            if (valid) {
                Oracle.set(&output, base + present, value);
                present += 1;
            }
        }
        expandBits(&output, base, slots, present, .{ .bits = &validity, .start = start, .len = slots });
        try std.testing.expectEqualSlices(u8, &expected, &output);
    }
}

test "[unit] - [validity]: a grown bitmap keeps no bits past its last slot" {
    const gpa = std.testing.allocator;
    var batch: ColumnChunk = .{};
    defer batch.deinit(gpa);
    // Unused capacity holds stale ones, which a grown bitmap must not expose.
    try batch.validity_bits.ensureTotalCapacity(gpa, 4);
    @memset(batch.validity_bits.unusedCapacitySlice(), 0xff);
    try growBitmap(gpa, &batch.validity_bits, 10);
    for (0..10) |i| bits.set(batch.validity_bits.items, i, i % 3 == 0);
    batch.value_count = 10;
    trim(&batch);
    try std.testing.expectEqual(@as(usize, 2), batch.validity_bits.items.len);
    try std.testing.expectEqual(@as(u8, 0), batch.validity_bits.items[1] & 0xfc);
    try std.testing.expectEqual(@as(u8, 0x49), batch.validity_bits.items[0]);
}

test "[property] - [dictionary gather]: block gather matches a per-slot reference" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var dict: [2048 * 12]u8 = undefined;
    random.bytes(&dict);
    for (0..120) |_| {
        const widths = [_]usize{ 4, 7, 8, 12 };
        const width: usize = widths[random.uintLessThan(usize, widths.len)];
        // Validity starts at a random bit, so words straddle the bitmap's bytes.
        const offset = random.uintAtMost(usize, 9);
        const slots = random.uintAtMost(usize, 3000);
        const null_percent = random.uintAtMost(u8, 100);
        const validity = try gpa.alloc(u8, (offset + slots) / 8 + 9);
        defer gpa.free(validity);
        random.bytes(validity);
        var present: usize = 0;
        for (0..slots) |i| {
            const valid = random.uintLessThan(u8, 100) >= null_percent;
            bits.set(validity, offset + i, valid);
            present += @intFromBool(valid);
        }
        // Indices fit the index bit width, and the dictionary holds every index.
        const index_width: u8 = random.intRangeAtMost(u8, 1, encodings.max_bit_width);
        const dict_count = random.intRangeAtMost(usize, 1, @min(2048, @as(usize, 1) << @intCast(index_width)));
        const indices = try gpa.alloc(u32, present);
        defer gpa.free(indices);
        const runs = random.boolean();
        var run_value: u32 = 0;
        var run_left: usize = 0;
        for (indices) |*index| {
            if (runs) {
                if (run_left == 0) {
                    run_value = random.uintLessThan(u32, @intCast(dict_count));
                    run_left = 1 + random.uintAtMost(usize, 40);
                }
                run_left -= 1;
                index.* = run_value;
            } else {
                index.* = random.uintLessThan(u32, @intCast(dict_count));
            }
        }
        var encoded: std.Io.Writer.Allocating = .init(gpa);
        defer encoded.deinit();
        try encodings.encodeHybrid(u32, &encoded.writer, indices, index_width);

        // Reference: slot by slot, with the indices in order.
        const want = try gpa.alloc(u8, slots * width);
        defer gpa.free(want);
        var k: usize = 0;
        for (0..slots) |i| {
            const slot = want[i * width ..][0..width];
            if (bits.get(validity, offset + i)) {
                @memcpy(slot, dict[indices[k] * width ..][0..width]);
                k += 1;
            } else {
                @memset(slot, 0);
            }
        }
        const got = try gpa.alloc(u8, slots * width);
        defer gpa.free(got);
        var decoder = try encodings.RleDecoder.init(encoded.written(), index_width);
        const range: BitRange = .{ .bits = validity, .start = offset, .len = slots };
        const validity_range: ?BitRange = if (slots == present) null else range;
        switch (width) {
            4 => try gatherChunks(4, got, &dict, dict_count, &decoder, present, validity_range),
            7 => try gatherChunks(7, got, &dict, dict_count, &decoder, present, validity_range),
            8 => try gatherChunks(8, got, &dict, dict_count, &decoder, present, validity_range),
            12 => try gatherChunks(12, got, &dict, dict_count, &decoder, present, validity_range),
            else => unreachable,
        }
        try std.testing.expectEqualSlices(u8, want, got);
    }
}

test "[property] - [BYTE_STREAM_SPLIT]: lane expansion matches the per-slot reference" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for (0..300) |_| {
        const width: usize = if (random.boolean()) 4 else 8;
        const slots = random.uintAtMost(usize, 700);
        // With validity, the page holds `present` values; without, every slot does.
        const with_validity = random.boolean();
        const validity = try gpa.alloc(u8, slots / 8 + 9);
        defer gpa.free(validity);
        random.bytes(validity);
        var present = slots;
        if (with_validity) {
            present = 0;
            for (0..slots) |i| {
                bits.set(validity, i, random.boolean());
                present += @intFromBool(bits.get(validity, i));
            }
        }
        const total = present + random.uintAtMost(usize, 300);
        const base = random.uintAtMost(usize, total - present);
        const body = try gpa.alloc(u8, width * total);
        defer gpa.free(body);
        random.bytes(body);
        const range: ?BitRange = if (with_validity) .{ .bits = validity, .start = 0, .len = slots } else null;
        const want = try gpa.alloc(u8, slots * width);
        defer gpa.free(want);
        const got = try gpa.alloc(u8, slots * width);
        defer gpa.free(got);
        splitStreamsAny(width, want, body, total, base, present, range);
        if (width == 4) {
            splitStreams(4, got, body, total, base, present, range);
        } else {
            splitStreams(8, got, body, total, base, present, range);
        }
        try std.testing.expectEqualSlices(u8, want, got);
    }
}

test "[unit] - [decode]: dense dictionary gather fills runs and decodes packed blocks" {
    // Bit width 2: an RLE run of ten 2s, then one bit-packed group
    // 0,1,2,0,1,2,0,1 of which the first two values are taken.
    const body = [_]u8{ 20, 2, 3, 0x24, 0x49 };
    const dict = [_]u32{ 10, 20, 30 };
    const expected = @as([10]u32, @splat(30)) ++ [_]u32{ 10, 20 };
    var region: [48]u8 align(4) = undefined;
    var decoder = try encodings.RleDecoder.init(&body, 2);
    try gatherDense(4, &region, std.mem.sliceAsBytes(&dict), dict.len, &decoder, expected.len);
    try std.testing.expectEqualSlices(u32, &expected, std.mem.bytesAsSlice(u32, &region));

    const wide = [_]u64{ 7, 8, 9 };
    const wide_expected = @as([10]u64, @splat(9)) ++ [_]u64{ 7, 8 };
    var wide_region: [96]u8 align(8) = undefined;
    var wide_decoder = try encodings.RleDecoder.init(&body, 2);
    try gatherDense(8, &wide_region, std.mem.sliceAsBytes(&wide), wide.len, &wide_decoder, wide_expected.len);
    try std.testing.expectEqualSlices(u64, &wide_expected, std.mem.bytesAsSlice(u64, &wide_region));

    // The run's index 2 is past a two-entry dictionary.
    var short = try encodings.RleDecoder.init(&body, 2);
    try std.testing.expectError(error.CorruptPage, gatherDense(4, &region, std.mem.sliceAsBytes(dict[0..2]), 2, &short, expected.len));
}

test "[failure] - [decode]: an index equal to the dictionary's size is corrupt in a run and in a packed group" {
    const dict = [_]i32{ 10, 20, 30 };
    var out: [8]i32 = undefined;
    // A run of eight, and one group of eight packed at two bits, each with the largest index 2
    // and then with 3.
    for ([_]struct { bytes: []const u8, valid: bool }{
        .{ .bytes = &.{ 16, 2 }, .valid = true },
        .{ .bytes = &.{ 16, 3 }, .valid = false },
        .{ .bytes = &.{ 3, 0b10_01_00_10, 0b00_10_01_00 }, .valid = true },
        .{ .bytes = &.{ 3, 0b10_01_00_10, 0b11_10_01_00 }, .valid = false },
    }) |case| {
        var decoder = try encodings.RleDecoder.init(case.bytes, 2);
        const result = gatherDense(4, std.mem.sliceAsBytes(&out), std.mem.sliceAsBytes(&dict), dict.len, &decoder, out.len);
        if (case.valid) try result else try std.testing.expectError(error.CorruptPage, result);
    }
}

test "[unit] - [decode]: seven-byte dictionary gather moves whole entries" {
    // Three 7-byte entries. With a spare byte after them, each value but the last moves
    // as one 8-byte word; without it, every value takes the exact copy. The results match.
    const entries = [_]u8{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21 };
    var padded: [32]u8 = @splat(0);
    @memcpy(padded[0..entries.len], &entries);
    // A bit-packed group of eight 8-bit indices, then an RLE run of ten 2s.
    const packed_indices = [_]u8{ 0x03, 2, 0, 1, 1, 0, 2, 2, 1 };
    const packed_values = [_]usize{ 2, 0, 1, 1, 0, 2, 2, 1 };
    const run = [_]u8{ 20, 2 };
    for ([_][]const u8{ padded[0 .. entries.len + 1], &entries }) |dict| {
        var region: [7 * 10]u8 = undefined;
        var packed_decoder = try encodings.RleDecoder.init(&packed_indices, 8);
        try gatherDense(7, &region, dict, 3, &packed_decoder, packed_values.len);
        for (packed_values, 0..) |index, slot| try std.testing.expectEqualSlices(u8, entries[index * 7 ..][0..7], region[slot * 7 ..][0..7]);

        var run_decoder = try encodings.RleDecoder.init(&run, 8);
        try gatherDense(7, &region, dict, 3, &run_decoder, 10);
        for (0..10) |slot| try std.testing.expectEqualSlices(u8, entries[14..21], region[slot * 7 ..][0..7]);
    }
}

const dictionary_test_column: metadata.Column = .{ .node = 0, .path = &.{"s"}, .physical_type = .byte_array, .type_length = 0, .max_definition_level = 1, .max_repetition_level = 0, .element_definition_level = 0 };
const dictionary_test_required: metadata.Column = .{ .node = 0, .path = &.{"s"}, .physical_type = .byte_array, .type_length = 0, .max_definition_level = 0, .max_repetition_level = 0, .element_definition_level = 0 };

const dictionary_test_dict_body = [_]u8{ 2, 0, 0, 0, 'a', 'b', 0, 0, 0, 0, 3, 0, 0, 0, 'c', 'd', 'e' };
const dictionary_test_dict_header: metadata.PageHeader = .{ .page_type = .dictionary_page, .uncompressed_size = 17, .compressed_size = 17, .dictionary = .{ .num_values = 3, .encoding = .plain } };
// Definition levels 1, 1, 0, 1 (runs of two 1s, one 0, one 1), then bit width 2 and
// one bit-packed group of indices 0, 2, 1.
const dictionary_test_rle_body = [_]u8{ 6, 0, 0, 0, 4, 1, 2, 0, 2, 1, 2, 3, 24, 0 };
const dictionary_test_rle_header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 14, .compressed_size = 14, .data = .{ .num_values = 4, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
// Definition levels 1, 1, then "x" and "yz" as PLAIN values.
const dictionary_test_plain_body = [_]u8{ 2, 0, 0, 0, 4, 1, 1, 0, 0, 0, 'x', 2, 0, 0, 0, 'y', 'z' };
const dictionary_test_plain_header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 17, .compressed_size = 17, .data = .{ .num_values = 2, .encoding = .plain, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };

/// Decodes the dictionary test pages into `batch`, which must be a dictionary
/// window, `step` entries at a time.
fn decodeDictionaryTestPages(allocator: std.mem.Allocator, scratch: *Scratch, batch: *ColumnChunk, step: usize) Error!void {
    setColumn(batch, dictionary_test_column, .spaced);
    const ctx: Context = .{ .allocator = allocator, .scratch_allocator = allocator, .scratch = scratch, .column = dictionary_test_column, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    try decodeDictionaryTestPage(ctx, batch, dictionary_test_rle_header, &dictionary_test_rle_body, step);
    try decodeDictionaryTestPage(ctx, batch, dictionary_test_plain_header, &dictionary_test_plain_body, step);
}

fn decodeDictionaryTestPage(ctx: Context, batch: *ColumnChunk, header: metadata.PageHeader, body: []const u8, step: usize) Error!void {
    var cursor: Cursor = .{};
    const count = try startDataPage(ctx, batch, &cursor, .{ .header = header, .payload = body, .offset = 0 });
    var left = count;
    while (left > 0) {
        const n = @min(step, left);
        try decodeEntries(ctx, batch, &cursor, n, null);
        left -= n;
    }
    try checkEnd(&cursor);
}

fn expectDictionaryTestWindow(batch: *const ColumnChunk) !void {
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 0, 2, 3, 4 }, batch.dictionaryIndices());
    // Each slot charges its plain length and its 4-byte index: plain lengths 2, 3, 0, 0, 1, 2.
    try std.testing.expectEqualSlices(u32, &.{ 0, 6, 13, 17, 21, 26, 32 }, batch.offsets.items);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 5, 5, 6, 8 }, batch.dict_offsets.items);
    try std.testing.expectEqualStrings("abcdexyz", batch.bytes.items);
    try std.testing.expect(batch.isNull(2) and !batch.isNull(3));
    try std.testing.expectEqual(@as(usize, 5), batch.dictionaryLen(6));
    try std.testing.expectEqual(@as(usize, 2), batch.dictionaryLen(3));
    try std.testing.expectEqual(@as(usize, 2), batch.dictionaryLen(2));
    try std.testing.expectEqual(@as(usize, 1), batch.dictionaryLen(1));
}

test "[unit] - [borrowed values]: a PLAIN step lends the page's values and a later step copies them" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{};
    defer batch.deinit(gpa);
    const column: Column = .{ .node = 0, .path = &.{"v"}, .physical_type = .int32, .type_length = 0, .max_definition_level = 0, .max_repetition_level = 0, .element_definition_level = 0 };
    setColumn(&batch, column, .spaced);
    // Four required INT32 values, PLAIN: 7, -1, 300, 9.
    const body = [_]u8{ 7, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0x2c, 0x01, 0, 0, 9, 0, 0, 0 };
    const header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = body.len, .compressed_size = body.len, .data = .{ .num_values = 4, .encoding = .plain, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    for ([_]bool{ true, false }) |borrow| {
        batch.clear();
        const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = column, .compression = .uncompressed, .options = .{ .borrow_values = borrow } };
        var cursor: Cursor = .{};
        _ = try startDataPage(ctx, &batch, &cursor, .{ .header = header, .payload = &body, .offset = 0 });
        try decodeEntries(ctx, &batch, &cursor, 3, null);
        if (borrow) {
            try std.testing.expectEqual(@as([*]const u8, &body), batch.borrowed_values.?.ptr);
            try std.testing.expectEqual(@as(usize, 12), batch.borrowed_values.?.len);
            try std.testing.expectEqual(@as(usize, 0), batch.value_bytes.items.len);
        } else {
            try std.testing.expectEqual(@as(?[]const u8, null), batch.borrowed_values);
        }
        // A second step into the same batch needs one buffer for all four values.
        try decodeEntries(ctx, &batch, &cursor, 1, null);
        try checkEnd(&cursor);
        try std.testing.expectEqual(@as(?[]const u8, null), batch.borrowed_values);
        const values = try batch.values(i32);
        try std.testing.expectEqual(@as(usize, 4), values.len);
        for ([_]i32{ 7, -1, 300, 9 }, values) |expected, actual| try std.testing.expectEqual(expected, actual);
    }
}

test "[unit] - [dictionary output]: one window dictionary holds dictionary and PLAIN pages" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{ .dictionary = true };
    defer batch.deinit(gpa);
    try decodeDictionaryTestPages(gpa, &scratch, &batch, 6);
    try expectDictionaryTestWindow(&batch);
}

test "[unit] - [dictionary output]: batch boundaries inside a page decode the same window" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{ .dictionary = true };
    defer batch.deinit(gpa);
    try decodeDictionaryTestPages(gpa, &scratch, &batch, 1);
    try expectDictionaryTestWindow(&batch);
}

test "[unit] - [dictionary output]: an all-null page references no entry" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{ .dictionary = true };
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_column, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_column, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    // Definition level 0 for three rows: one RLE run, and no values.
    const body = [_]u8{ 2, 0, 0, 0, 6, 0 };
    const header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = body.len, .compressed_size = body.len, .data = .{ .num_values = 3, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try decodeDictionaryTestPage(ctx, &batch, header, &body, 3);
    try std.testing.expectEqual(@as(usize, 3), batch.value_count);
    try std.testing.expectEqual(@as(usize, 0), batch.dictionaryLen(3));
    try std.testing.expectEqualSlices(u32, &.{ 0, 0, 0 }, batch.dictionaryIndices());
    try std.testing.expectEqual(@as(usize, 1), batch.dict_offsets.items.len);
}

test "[failure] - [dictionary output]: an index bit width past 32 is corrupt even when every value is null" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{ .dictionary = true };
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_column, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_column, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    // Definition level 0 for three rows, then the index bit width 204 with no index bits.
    const body = [_]u8{ 2, 0, 0, 0, 6, 0, 204 };
    const header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = body.len, .compressed_size = body.len, .data = .{ .num_values = 3, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try std.testing.expectError(error.CorruptPage, decodeDictionaryTestPage(ctx, &batch, header, &body, 3));
}

test "[failure] - [pages]: an uncompressed page whose header gives another size is corrupt" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{ .dictionary = true };
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_column, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_column, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    // Definition level 0 for three rows: a valid body, one byte shorter than its header says.
    const body = [_]u8{ 2, 0, 0, 0, 6, 0 };
    const v1: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = body.len + 1, .compressed_size = body.len, .data = .{ .num_values = 3, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try std.testing.expectError(error.CorruptPage, decodeDictionaryTestPage(ctx, &batch, v1, &body, 3));
    // A v2 page stores its levels apart; an unflagged values section must also match.
    const levels = [_]u8{ 6, 0 };
    const v2: metadata.PageHeader = .{ .page_type = .data_page_v2, .uncompressed_size = levels.len + 1, .compressed_size = levels.len, .data_v2 = .{ .num_values = 3, .num_nulls = 3, .num_rows = 3, .encoding = .rle_dictionary, .definition_levels_byte_length = levels.len, .repetition_levels_byte_length = 0, .is_compressed = false } };
    try std.testing.expectError(error.CorruptPage, decodeDictionaryTestPage(ctx, &batch, v2, &levels, 3));
}

test "[unit] - [dictionary output]: a new chunk dictionary replaces the previous mapping" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{ .dictionary = true };
    defer batch.deinit(gpa);
    try decodeDictionaryTestPages(gpa, &scratch, &batch, 6);
    // A new chunk whose only entry is "q", referenced by index 0, must not reuse
    // the entries mapped by the previous chunk.
    batch.clear();
    scratch.dict_count = 0;
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_required, .compression = .uncompressed, .options = .{} };
    const dict_body = [_]u8{ 1, 0, 0, 0, 'q' };
    const dict_header: metadata.PageHeader = .{ .page_type = .dictionary_page, .uncompressed_size = 5, .compressed_size = 5, .dictionary = .{ .num_values = 1, .encoding = .plain } };
    try decodeDictionary(ctx, &batch, dict_header, &dict_body);
    // Bit width 1, one RLE run of two 0s.
    const body = [_]u8{ 1, 4, 0 };
    const header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 3, .compressed_size = 3, .data = .{ .num_values = 2, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try decodeDictionaryTestPage(ctx, &batch, header, &body, 2);
    try std.testing.expectEqualSlices(u32, &.{ 0, 0 }, batch.dictionaryIndices());
    try std.testing.expectEqualStrings("q", batch.bytes.items);
}

test "[failure] - [dictionary output]: an index past the chunk dictionary is corrupt" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{ .dictionary = true };
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_required, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_required, .compression = .uncompressed, .options = .{} };
    const dict_body = [_]u8{ 2, 0, 0, 0, 'a', 'b' };
    const dict_header: metadata.PageHeader = .{ .page_type = .dictionary_page, .uncompressed_size = 6, .compressed_size = 6, .dictionary = .{ .num_values = 1, .encoding = .plain } };
    try decodeDictionary(ctx, &batch, dict_header, &dict_body);
    // Bit width 2, one RLE run of a single index 3, past a one-entry dictionary.
    const body = [_]u8{ 2, 2, 3 };
    const header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 3, .compressed_size = 3, .data = .{ .num_values = 1, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try std.testing.expectError(error.CorruptPage, decodeDictionaryTestPage(ctx, &batch, header, &body, 1));
}

fn decodeDictionaryWindowFixture(allocator: std.mem.Allocator) !void {
    var scratch: Scratch = .{};
    defer scratch.deinit(allocator);
    var batch: ColumnChunk = .{ .dictionary = true };
    defer batch.deinit(allocator);
    try decodeDictionaryTestPages(allocator, &scratch, &batch, 3);
}

test "[failure] - [dictionary output]: the window survives every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, decodeDictionaryWindowFixture, .{});
}

test "[unit] - [dictionary page]: a compressed dictionary is decompressed where it stays, not in the page body" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{};
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_required, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_required, .compression = .snappy, .options = .{} };
    // The dictionary "ab", "", "cde" as one Snappy literal of its 17 bytes.
    const stream = [_]u8{ 17, 16 << 2 } ++ dictionary_test_dict_body;
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &stream);
    try std.testing.expectEqualStrings("abcde", scratch.dict_values.items);
    try std.testing.expectEqualSlices(u32, &.{ 2, 2, 5 }, scratch.dict_ends.items);
    try std.testing.expectEqual(dictionary_test_dict_body.len + encodings.copy_window, scratch.dict_values.capacity);
    try std.testing.expectEqual(@as(usize, 0), scratch.decompressed.capacity);
}

test "[unit] - [dictionary page]: an uncompressed byte-array dictionary is copied to its own size and a gather's window" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: ColumnChunk = .{};
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_required, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_required, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    try std.testing.expectEqualStrings("abcde", scratch.dict_values.items);
    try std.testing.expectEqual(@as(usize, 5 + encodings.copy_window), scratch.dict_values.capacity);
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
    var values: reader_mod.ColumnChunk = .{ .physical_type = .int32, .len = 8, .value_count = 8, .row_count = 8 };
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
    var values: reader_mod.ColumnChunk = .{ .physical_type = .int64, .len = rows, .value_count = rows, .row_count = rows };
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
        try std.testing.expect(pages.scratch.decompressed.capacity <= snappy.window_capacity and pages.stored.capacity <= piece_bytes);
    }
    try std.testing.expectEqual(@as(usize, rows), read);
}
