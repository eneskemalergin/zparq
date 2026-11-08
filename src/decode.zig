//! Decodes column chunks into `Batch` values.
//!
//! A data page decodes in steps. `startDataPage` validates the page and keeps
//! its decompressed body, and a `Cursor` records where each level and value
//! decoder stands. `decodeEntries` then appends the next entries of that page
//! to a batch, so a leaf holds the values its caller asked for rather than a
//! whole page. Dictionaries stay in `Scratch` for the whole chunk, and every
//! page is decoded from the cursor alone. `decodeChunk` decodes a chunk
//! through the same steps.

const std = @import("std");

const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const codec = @import("codec.zig");
const delta = @import("encoding/delta.zig");
const dictionary = @import("encoding/dictionary.zig");
const metadata = @import("metadata.zig");
const page = @import("page.zig");
const plain = @import("encoding/plain.zig");
const rle = @import("rle.zig");

const Batch = batch_mod.Batch;
const Layout = batch_mod.Layout;
const Column = metadata.Column;

pub const Error = error{
    CorruptPage,
    Truncated,
    InvalidThrift,
    PageTooLarge,
    PageChecksumMismatch,
    ChunkTooLarge,
    DecodeTooLarge,
    UnsupportedEncoding,
    UnsupportedCompression,
    UnsupportedPhysicalType,
    UnsupportedPage,
    DecompressedSizeMismatch,
    CorruptCompressedData,
    OutOfMemory,
};

pub const Options = struct {
    verify_checksums: bool = true,
    max_page_bytes: u32 = 64 * 1024 * 1024,
    max_decode_bytes: usize = std.math.maxInt(usize),
};

/// Byte buffer aligned for the fixed-width values it holds.
const DecodeBuffer = std.array_list.Aligned(u8, .@"16");

/// Where one chunk dictionary entry sits in the window's dictionary. The entry
/// is mapped while `stamp` equals the scratch's generation.
const DictSlot = struct { index: u32 = 0, stamp: u32 = 0 };

/// Decode buffers reused across pages and chunks.
pub const Scratch = struct {
    decompressed: DecodeBuffer = .empty,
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

pub const Chunk = struct {
    /// Stored bytes from the chunk's first page to its end, which may run
    /// past the declared end by the reader's padding.
    bytes: []const u8,
    column: Column,
    codec: metadata.Codec,
    num_values: u64,
    /// Offset in `bytes` of the chunk's declared end. A page must start before it.
    declared_bytes: usize = std.math.maxInt(usize),
};

/// Bytes of retained capacity that a decode into `batch` counts against its
/// decode budget: the batch and scratch buffers, before any growth.
pub fn retainedBytes(batch: *const Batch, scratch: *const Scratch) u128 {
    var used: u128 = batchBytes(batch) + dictionaryBytes(batch);
    inline for (.{ scratch.decompressed, scratch.indices, scratch.levels, scratch.bitmap, scratch.dict_values, scratch.dict_ends, scratch.dict_map, scratch.previous, scratch.temp_bytes, scratch.temp_ends }) |list| {
        used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
    }
    return used;
}

/// Bytes of capacity held by the buffers of `batch`, except its dictionary offsets.
pub fn batchBytes(batch: *const Batch) u128 {
    var used: u128 = 0;
    inline for (.{ batch.validity_bits, batch.value_bytes, batch.offsets, batch.bytes, batch.def_levels, batch.rep_levels }) |list| {
        used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
    }
    return used;
}

/// Bytes of capacity held by the dictionary offsets of `batch`. Only a
/// dictionary batch holds any, so a plain batch counts zero here.
pub fn dictionaryBytes(batch: *const Batch) u128 {
    return @as(u128, batch.dict_offsets.capacity) * @sizeOf(u32);
}

/// Allocators, scratch, and column of one decoding call. `allocator` grows
/// batches; `scratch_allocator` grows `scratch` and codec state.
pub const Context = struct {
    allocator: std.mem.Allocator,
    scratch_allocator: std.mem.Allocator,
    scratch: *Scratch,
    column: Column,
    compression: metadata.Codec,
    options: Options,
};

/// Decoder of one level section.
const Levels = union(enum) {
    none,
    rle: rle.Decoder,
    msb: rle.MsbDecoder,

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
pub const Cursor = struct {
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
    indices: ?rle.Decoder = null,
    /// DELTA_BINARY_PACKED values; delta lengths; suffix lengths of a delta
    /// byte array; prefix lengths of a delta byte array.
    values: delta.Decoder = .{ .src = &.{} },
    lengths: delta.Decoder = .{ .src = &.{} },
    prefixes: delta.Decoder = .{ .src = &.{} },
    /// Byte offset of the next byte-array data of a delta encoding.
    data_pos: usize = 0,
};

/// One decoding step: the context, the batch appended to, and the cursor.
const Step = struct {
    ctx: Context,
    batch: *Batch,
    cursor: *Cursor,
};

const Counts = struct {
    /// Entries at the maximum definition level.
    present: usize,
    /// Value slots the entries add to the batch.
    slots: usize,
};

const BitRange = struct {
    bits: []const u8,
    start: usize,
    len: usize,

    fn get(range: BitRange, i: usize) bool {
        return bits.get(range.bits, range.start + i);
    }
};

/// Entries counted per step when a page is counted for BYTE_STREAM_SPLIT.
const COUNT_STEP = 4096;

/// Decodes every value of `chunk` into `batch`, replacing its contents.
/// `allocator` grows the batch; `scratch_allocator` grows `scratch`.
pub fn decodeChunk(
    allocator: std.mem.Allocator,
    scratch_allocator: std.mem.Allocator,
    scratch: *Scratch,
    chunk: Chunk,
    layout: Layout,
    options: Options,
    batch: *Batch,
) Error!void {
    if (chunk.num_values > std.math.maxInt(u32)) return error.ChunkTooLarge;
    switch (chunk.column.physical_type) {
        .boolean, .int32, .int64, .int96, .float, .double, .byte_array, .fixed_len_byte_array => {},
        _ => return error.UnsupportedPhysicalType,
    }
    const entries: usize = @intCast(chunk.num_values);
    batch.clear();
    setColumn(batch, chunk.column, layout);
    scratch.dict_count = 0;
    const context: Context = .{
        .allocator = allocator,
        .scratch_allocator = scratch_allocator,
        .scratch = scratch,
        .column = chunk.column,
        .compression = chunk.codec,
        .options = options,
    };
    var reserve_guard: Guard = .{};
    const reserving = try reserve_guard.enter(context, batch);
    reserveInner(reserving, batch, entries) catch |err| return reserve_guard.map(err);
    var cursor: Cursor = .{};
    var pages: page.Iterator = .{ .bytes = chunk.bytes, .start_limit = chunk.declared_bytes };
    var seen_data_page = false;
    while (batch.len < entries) {
        const current = (try pages.next()) orelse return error.Truncated;
        try checkPage(options, current.header, current.payload);
        switch (current.header.page_type) {
            .dictionary_page => {
                if (seen_data_page or scratch.dict_count != 0) return error.CorruptPage;
                try decodeDictionary(context, batch, current.header, current.payload);
            },
            .data_page, .data_page_v2 => {
                seen_data_page = true;
                const count = try startDataPage(context, batch, &cursor, current);
                if (count > entries - batch.len) return error.CorruptPage;
                try decodeEntries(context, batch, &cursor, count, true);
                try finishDataPage(&cursor);
            },
            .index_page => {},
            _ => return error.UnsupportedPage,
        }
    }
    // Bytes left in the chunk after its last value must be empty pages.
    if (entries > 0) while (try pages.next()) |tail| try checkTrailingPage(tail.header);
    trim(batch);
}

/// Reserves the batch buffers for a chunk of `entries` entries, so a chunk
/// whose header overstates its size fails against the budget before any page is read.
fn reserveInner(ctx: Context, batch: *Batch, entries: usize) Error!void {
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
            const len = std.math.mul(usize, entries, valueWidth(batch)) catch return error.ChunkTooLarge;
            try batch.value_bytes.ensureTotalCapacity(allocator, len);
        },
    }
    if (batch.max_definition_level > 1 or batch.max_repetition_level > 0) try batch.def_levels.ensureTotalCapacity(allocator, entries);
    if (batch.max_repetition_level > 0) try batch.rep_levels.ensureTotalCapacity(allocator, entries);
}

/// Checks a page that follows a chunk's last value. The pages of a chunk fill its
/// declared size, so what follows the values is an index page or an empty data page.
pub fn checkTrailingPage(header: page.Header) Error!void {
    switch (header.page_type) {
        .index_page => {},
        .data_page => if (header.data.?.num_values != 0) return error.CorruptPage,
        .data_page_v2 => if (header.data_v2.?.num_values != 0) return error.CorruptPage,
        else => return error.CorruptPage,
    }
}

/// Checks a page against the page size limit and, when enabled, its CRC.
pub fn checkPage(options: Options, header: page.Header, payload: []const u8) Error!void {
    if (header.uncompressed_size > options.max_page_bytes) return error.PageTooLarge;
    if (options.verify_checksums and !page.checksumMatches(header, payload)) return error.PageChecksumMismatch;
}

/// Sets the column fields of `batch` for `column` and keeps its values.
pub fn setColumn(batch: *Batch, column: Column, layout: Layout) void {
    batch.physical_type = column.physical_type;
    batch.type_length = if (column.physical_type == .fixed_len_byte_array) @intCast(column.type_length) else 0;
    batch.max_definition_level = column.max_definition_level;
    batch.max_repetition_level = column.max_repetition_level;
    batch.element_definition_level = column.element_definition_level;
    batch.layout = layout;
}

/// Decodes a dictionary page into the chunk's dictionary in `ctx.scratch`.
/// The caller validates page order and keeps the dictionary until the chunk ends.
pub fn decodeDictionary(ctx: Context, batch: *const Batch, header: page.Header, payload: []const u8) Error!void {
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    decodeDictionaryInner(inner, header, payload, batch.dictionary) catch |err| return guard.map(err);
}

/// Validates a data page and starts decoding it: keeps its body and level
/// and value decoders in `cursor`, and returns its entry count. No entries
/// are decoded until `decodeEntries` is called.
pub fn startDataPage(ctx: Context, batch: *const Batch, cursor: *Cursor, current: page.Page) Error!usize {
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    return startDataPageInner(inner, cursor, current) catch |err| return guard.map(err);
}

/// Appends the next `n` entries of the page in `cursor` to `batch`. `n` must
/// not exceed `cursor.left`. With `check_first`, the first entry of an empty
/// batch must start a record.
pub fn decodeEntries(ctx: Context, batch: *Batch, cursor: *Cursor, n: usize, check_first: bool) Error!void {
    if (n > cursor.left) return error.CorruptPage;
    if (n == 0) return;
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    decodeEntriesInner(inner, batch, cursor, n, check_first) catch |err| return guard.map(err);
}

/// Checks that a page ended with all of its entries and values.
pub fn finishDataPage(cursor: *Cursor) Error!void {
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
            if (used != cursor.body.len) return error.CorruptPage;
        },
        else => {},
    }
}

fn decodeDictionaryInner(ctx: Context, header: page.Header, payload: []const u8, dictionary_output: bool) Error!void {
    const info = header.dictionary.?;
    if (info.encoding != .plain and info.encoding != .plain_dictionary) return error.UnsupportedEncoding;
    const body = try decompress(ctx, payload, header.uncompressed_size);
    const count: usize = info.num_values;
    const scratch = ctx.scratch;
    scratch.dict_values.clearRetainingCapacity();
    scratch.dict_ends.clearRetainingCapacity();
    switch (ctx.column.physical_type) {
        .boolean => return error.UnsupportedEncoding,
        .byte_array => {
            if (count > body.len / 4) return error.CorruptPage;
            try scratch.dict_ends.resize(ctx.scratch_allocator, count);
            if (ctx.compression == .uncompressed) {
                try decodeDictionaryByteArrays(ctx.scratch_allocator, body, scratch);
            } else {
                // The decompressed body is owned by the decoder, so its entries move
                // to the front of it, without their length prefixes, and it becomes the
                // dictionary as a fixed-width dictionary's body does. The old dictionary
                // buffer serves as the next page's body, so no second page-sized copy is kept.
                const total = try compactByteArrays(scratch.decompressed.items, scratch.dict_ends.items);
                std.mem.swap(DecodeBuffer, &scratch.dict_values, &scratch.decompressed);
                scratch.dict_values.shrinkAndFree(ctx.scratch_allocator, total);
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
            if (ctx.compression == .uncompressed) {
                try scratch.dict_values.resize(ctx.scratch_allocator, len);
                @memcpy(scratch.dict_values.items, body[0..len]);
            } else {
                // The decompressed body already holds the values, so it becomes
                // the dictionary, and the old dictionary buffer serves as the
                // next page's body.
                std.mem.swap(DecodeBuffer, &scratch.dict_values, &scratch.decompressed);
                // The buffer came from the page body it was swapped with, so it is
                // trimmed to the dictionary; the next page body reuses the old
                // dictionary buffer.
                scratch.dict_values.shrinkAndFree(ctx.scratch_allocator, len);
            }
        },
        _ => return error.UnsupportedPhysicalType,
    }
    scratch.dict_count = count;
}

fn startDataPageInner(ctx: Context, cursor: *Cursor, current: page.Page) Error!usize {
    const header = current.header;
    const column = ctx.column;
    cursor.* = .{};
    ctx.scratch.previous.clearRetainingCapacity();
    var count: usize = 0;
    switch (header.page_type) {
        .data_page => {
            const info = header.data.?;
            const n: usize = info.num_values;
            count = n;
            try checkEncoding(column.physical_type, info.encoding);
            const body = try decompress(ctx, current.payload, header.uncompressed_size);
            var pos: usize = 0;
            if (column.max_repetition_level > 0) cursor.rep = try levelsSection(body, &pos, info.repetition_level_encoding, column.max_repetition_level, n);
            if (column.max_definition_level > 0) cursor.def = try levelsSection(body, &pos, info.definition_level_encoding, column.max_definition_level, n);
            try beginValues(ctx, cursor, body[pos..], info.encoding, n);
        },
        .data_page_v2 => {
            const info = header.data_v2.?;
            const n: usize = info.num_values;
            count = n;
            try checkEncoding(column.physical_type, info.encoding);
            const payload = current.payload;
            const rep_len: usize = info.repetition_levels_byte_length;
            const def_len: usize = info.definition_levels_byte_length;
            if (rep_len + def_len > payload.len) return error.CorruptPage;
            if (column.max_repetition_level > 0) {
                try rle.checkCount(payload[0..rep_len], rle.bitWidth(column.max_repetition_level), n);
                cursor.rep = .{ .rle = try rle.Decoder.init(payload[0..rep_len], rle.bitWidth(column.max_repetition_level)) };
            }
            if (column.max_definition_level > 0) {
                try rle.checkCount(payload[rep_len..][0..def_len], rle.bitWidth(column.max_definition_level), n);
                cursor.def = .{ .rle = try rle.Decoder.init(payload[rep_len..][0..def_len], rle.bitWidth(column.max_definition_level)) };
            }
            const stored = payload[rep_len + def_len ..];
            const levels_size = rep_len + def_len;
            const values_size = std.math.sub(usize, header.uncompressed_size, levels_size) catch return error.CorruptPage;
            // Some writers store a codec stream for an empty values section;
            // with nothing to decode, the codec is skipped.
            const body: []const u8 = if (values_size == 0)
                &.{}
            else if (info.is_compressed)
                try decompress(ctx, stored, values_size)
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

fn decompress(ctx: Context, payload: []const u8, uncompressed_size: usize) Error![]const u8 {
    // An uncompressed body is read in place; its header must still give its size.
    if (ctx.compression == .uncompressed) return if (payload.len == uncompressed_size) payload else error.CorruptPage;
    if (!codec.isSupported(ctx.compression)) return error.UnsupportedCompression;
    // A page body is sized to its page. `resize` alone keeps up to half again
    // as much capacity, and the leaf holds that until its next page.
    try ctx.scratch.decompressed.ensureTotalCapacityPrecise(ctx.scratch_allocator, uncompressed_size);
    try ctx.scratch.decompressed.resize(ctx.scratch_allocator, uncompressed_size);
    try codec.decompress(&ctx.scratch.codec, ctx.compression, payload, ctx.scratch.decompressed.items);
    return ctx.scratch.decompressed.items;
}

/// Byte width of one fixed-width value of `column`, or 0 for byte arrays and booleans.
fn columnWidth(column: Column) usize {
    return switch (column.physical_type) {
        .int32, .float => 4,
        .int64, .double => 8,
        .int96 => 12,
        .fixed_len_byte_array => std.math.cast(usize, column.type_length) orelse 0,
        else => 0,
    };
}

/// Byte width of one fixed-width value slot.
fn valueWidth(batch: *const Batch) usize {
    return switch (batch.physical_type) {
        .int32, .float => 4,
        .int64, .double => 8,
        .int96 => 12,
        .fixed_len_byte_array => batch.type_length,
        .boolean, .byte_array => 0,
        _ => unreachable,
    };
}

/// Reads one level section of a v1 page at `pos.*`, advancing `pos` past it.
fn levelsSection(body: []const u8, pos: *usize, encoding: metadata.Encoding, max_level: u16, n: usize) Error!Levels {
    const width = rle.bitWidth(max_level);
    switch (encoding) {
        .rle => {
            if (body.len - pos.* < 4) return error.CorruptPage;
            const len = std.mem.readInt(u32, body[pos.*..][0..4], .little);
            if (len > body.len - pos.* - 4) return error.CorruptPage;
            const section = body[pos.* + 4 ..][0..len];
            try rle.checkCount(section, width, n);
            pos.* += 4 + @as(usize, len);
            return .{ .rle = try rle.Decoder.init(section, width) };
        },
        .bit_packed => {
            const rest = body[pos.*..];
            const decoder = try rle.MsbDecoder.init(rest, width);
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
            cursor.indices = try rle.Decoder.init(body[4..][0..len], 1);
        },
        .delta_binary_packed => cursor.values = .init(body),
        .delta_length_byte_array => {
            var probe: delta.Decoder = .init(body);
            cursor.data_pos = try probe.skipAll(i32);
            cursor.lengths = .init(body);
        },
        .delta_byte_array => {
            var prefix_probe: delta.Decoder = .init(body);
            const prefix_end = try prefix_probe.skipAll(i32);
            var suffix_probe: delta.Decoder = .init(body[prefix_end..]);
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
            if (body.len > 0 and body[0] > rle.MAX_BIT_WIDTH) return error.CorruptPage;
        },
        .byte_stream_split => {
            if (column.max_definition_level == 0) {
                cursor.present_total = n;
            } else {
                var def_copy = cursor.def;
                cursor.present_total = try countPresent(ctx, &def_copy, n, column.max_definition_level);
            }
            const width = columnWidth(column);
            const total_bytes = std.math.mul(usize, cursor.present_total, width) catch return error.CorruptPage;
            if (total_bytes > body.len) return error.CorruptPage;
        },
        else => {},
    }
}

/// Counts the entries of `levels` at `max_level`, reading them in steps. The
/// caller passes a copy, since the decoder advances.
fn countPresent(ctx: Context, levels: *Levels, n: usize, max_level: u16) Error!usize {
    var total: usize = 0;
    var left = n;
    while (left > 0) {
        const m = @min(left, COUNT_STEP);
        try ctx.scratch.levels.resize(ctx.scratch_allocator, m);
        const out = ctx.scratch.levels.items;
        try levels.decode(out, max_level);
        for (out) |level| total += @intFromBool(level == max_level);
        left -= m;
    }
    return total;
}

fn bitmapDecoder(levels: *Levels) ?*rle.Decoder {
    return switch (levels.*) {
        .rle => |*decoder| decoder,
        else => null,
    };
}

fn record(batch: *Batch, n: usize, counts: Counts) Counts {
    batch.null_count += n - counts.present;
    batch.null_slots += counts.slots - counts.present;
    return counts;
}

fn countRows(batch: *Batch, rep: []const u16, check_first: bool) Error!void {
    if (rep.len == 0) return;
    if (check_first and rep[0] != 0) return error.CorruptPage;
    var rows: usize = 0;
    for (rep) |level| rows += @intFromBool(level == 0);
    batch.row_count += rows;
}

/// Drops the bitmap bytes past the value slots, so the batch ends at its last slot,
/// and clears the bits of the last byte past the last slot.
fn trim(batch: *Batch) void {
    const bitmap_len = (batch.value_count + 7) / 8;
    if (batch.validity_bits.items.len > bitmap_len) batch.validity_bits.shrinkRetainingCapacity(bitmap_len);
    if (batch.validity_bits.items.len == bitmap_len and batch.value_count % 8 != 0) {
        const keep: u16 = (@as(u16, 1) << @intCast(batch.value_count % 8)) - 1;
        batch.validity_bits.items[bitmap_len - 1] &= @truncate(keep);
    }
    if (batch.physical_type == .boolean and batch.value_bytes.items.len > bitmap_len) batch.value_bytes.shrinkRetainingCapacity(bitmap_len);
}

fn decodeEntriesInner(ctx: Context, batch: *Batch, cursor: *Cursor, n: usize, check_first: bool) Error!void {
    if (batch.physical_type == .byte_array and batch.offsets.items.len == 0) try batch.offsets.append(ctx.allocator, 0);
    if (batch.dictionary and batch.dict_offsets.items.len == 0) try batch.dict_offsets.append(ctx.allocator, 0);
    const max_rep = ctx.column.max_repetition_level;
    if (max_rep > 0) {
        const out = try addSlice(ctx.allocator, &batch.rep_levels, n);
        try cursor.rep.decode(out, max_rep);
        try countRows(batch, out, check_first and batch.len == 0);
    } else {
        batch.row_count += n;
    }
    const step: Step = .{ .ctx = ctx, .batch = batch, .cursor = cursor };
    const counts = try levelStep(step, n);
    try valueStep(step, counts);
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
fn indexDecoder(step: Step) Error!*rle.Decoder {
    const cursor = step.cursor;
    if (cursor.indices == null) {
        const body = cursor.body;
        if (body.len == 0) return error.CorruptPage;
        cursor.indices = try rle.Decoder.init(body[1..], body[0]);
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

/// Appends the next `ends.len` byte arrays of a delta-encoded page to `bytes`
/// and writes their end offsets, absolute in `bytes`, to `ends`. With
/// `prefixed`, each value shares a prefix with the value before it, which for
/// the first value of a step is the last value of the previous step.
fn deltaArrays(step: Step, bytes: *std.ArrayList(u8), ends: []u32, prefixed: bool) Error!void {
    const ctx = step.ctx;
    const cursor = step.cursor;
    var prefixes: []const u32 = &.{};
    if (prefixed) {
        try ctx.scratch.indices.resize(ctx.scratch_allocator, ends.len);
        prefixes = ctx.scratch.indices.items;
        try cursor.prefixes.next(i32, signed(ctx.scratch.indices.items));
    }
    try cursor.lengths.next(i32, signed(ends));
    var from_scratch = true;
    var prev_start: usize = 0;
    var prev_len: usize = ctx.scratch.previous.items.len;
    for (ends, 0..) |*end, i| {
        const suffix: usize = end.*;
        if (suffix > std.math.maxInt(i32)) return error.CorruptPage;
        const prefix: usize = if (prefixed) prefixes[i] else 0;
        if (prefix > prev_len) return error.CorruptPage;
        if (suffix > cursor.body.len - cursor.data_pos) return error.CorruptPage;
        const length = prefix + suffix;
        const total = std.math.add(usize, bytes.items.len, length) catch return error.CorruptPage;
        if (total > std.math.maxInt(u32)) return error.CorruptPage;
        try bytes.ensureUnusedCapacity(ctx.allocator, length);
        const start = bytes.items.len;
        const value = bytes.addManyAsSliceAssumeCapacity(length);
        if (from_scratch) {
            plain.copyBytes(value[0..prefix], ctx.scratch.previous.items[0..prefix]);
        } else {
            plain.copyBytes(value[0..prefix], bytes.items[prev_start..][0..prefix]);
        }
        plain.copyBytes(value[prefix..], cursor.body[cursor.data_pos..][0..suffix]);
        cursor.data_pos += suffix;
        from_scratch = false;
        prev_start = start;
        prev_len = length;
        end.* = @intCast(total);
    }
    if (ends.len > 0) {
        ctx.scratch.previous.clearRetainingCapacity();
        try ctx.scratch.previous.appendSlice(ctx.scratch_allocator, bytes.items[prev_start..][0..prev_len]);
    }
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
            const present = try rle.decodeBitsFrom(decoder, target, start, n);
            return record(batch, n, .{ .present = present, .slots = if (spaced) n else present });
        }
    }
    const out: []u16 = if (keep) try addSlice(ctx.allocator, &batch.def_levels, n) else blk: {
        try ctx.scratch.levels.resize(ctx.scratch_allocator, n);
        break :blk ctx.scratch.levels.items;
    };
    try step.cursor.def.decode(out, max_def);
    var present: usize = 0;
    for (out) |level| present += @intFromBool(level == max_def);
    if (!spaced) return record(batch, n, .{ .present = present, .slots = present });
    // A slot exists for every entry at or below the innermost repeated node;
    // a flat column's element level is 0, so every entry is one.
    const element_def = batch.element_definition_level;
    var slots: usize = 0;
    for (out) |level| slots += @intFromBool(level >= element_def);
    try growBitmap(ctx.allocator, &batch.validity_bits, batch.value_count + slots);
    var slot = batch.value_count;
    for (out) |level| {
        if (level < element_def) continue;
        bits.set(batch.validity_bits.items, slot, level == max_def);
        slot += 1;
    }
    return record(batch, n, .{ .present = present, .slots = slots });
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
        @memset(grown, 0);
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
    switch (cursor.encoding) {
        .plain_dictionary, .rle_dictionary => if (present > 0) {
            if (ctx.scratch.dict_count == 0) return error.CorruptPage;
            const decoder = try indexDecoder(step);
            try decoder.decode(u32, dense);
            try mapChunkIndices(step, dense);
        },
        .plain => {
            const ends = try addSlice(ctx.allocator, &batch.dict_offsets, present);
            const consumed = try plain.decodeByteArrays(ctx.allocator, cursor.body[cursor.pos..], ends, &batch.bytes);
            cursor.pos += consumed;
            for (dense, 0..) |*index, k| index.* = @intCast(first_entry + k);
        },
        .delta_length_byte_array, .delta_byte_array => {
            const ends = try addSlice(ctx.allocator, &batch.dict_offsets, present);
            try deltaArrays(step, &batch.bytes, ends, cursor.encoding == .delta_byte_array);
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
fn appendDictionaryEntry(allocator: std.mem.Allocator, batch: *Batch, values: []const u8, ends: []const u32, index: u32) Error!void {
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
        .plain => {
            const consumed = try plain.decodeByteArrays(ctx.allocator, cursor.body[cursor.pos..], dense_ends, &batch.bytes);
            cursor.pos += consumed;
        },
        .delta_length_byte_array => try deltaArrays(step, &batch.bytes, dense_ends, false),
        .delta_byte_array => try deltaArrays(step, &batch.bytes, dense_ends, true),
        .plain_dictionary, .rle_dictionary => if (present > 0) {
            if (ctx.scratch.dict_count == 0) return error.CorruptPage;
            const decoder = try indexDecoder(step);
            // The windowed gather reads up to `dictionary.WINDOW` bytes past an entry's
            // start, so it takes the dictionary's spare capacity as well.
            try ctx.scratch.dict_values.ensureUnusedCapacity(ctx.scratch_allocator, dictionary.WINDOW);
            try dictionary.gatherByteArrays(ctx.allocator, ctx.scratch.dict_ends.items, ctx.scratch.dict_values.allocatedSlice(), decoder, dense_ends, &batch.bytes);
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
    const width = valueWidth(batch);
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
            try deltaArrays(step, temp, ctx.scratch.temp_ends.items, true);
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

/// Budget of the decoded bytes of one call, shared by its allocators.
const DecodeBudget = struct {
    used: usize,
    limit: usize,
    denied: bool = false,

    fn allows(budget: *DecodeBudget, extra: usize) bool {
        budget.denied = extra > budget.limit - budget.used;
        return !budget.denied;
    }
};

// These allocators exist only during decoding. They return backing allocations
// unchanged, so Batch and Scratch still free them through their original allocators.
const BudgetAllocator = struct {
    backing: std.mem.Allocator,
    budget: *DecodeBudget,

    fn allocator(owner: *BudgetAllocator) std.mem.Allocator {
        return .{ .ptr = owner, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const owner: *BudgetAllocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len)) return null;
        const result = owner.backing.rawAlloc(len, alignment, ra) orelse return null;
        owner.budget.used += len;
        return result;
    }

    fn resize(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const owner: *BudgetAllocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len -| bytes.len)) return false;
        if (!owner.backing.rawResize(bytes, alignment, len, ra)) return false;
        owner.budget.used = owner.budget.used - bytes.len + len;
        return true;
    }

    fn remap(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const owner: *BudgetAllocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len -| bytes.len)) return null;
        const result = owner.backing.rawRemap(bytes, alignment, len, ra) orelse return null;
        owner.budget.used = owner.budget.used - bytes.len + len;
        return result;
    }

    fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const owner: *BudgetAllocator = @ptrCast(@alignCast(ptr));
        owner.backing.rawFree(bytes, alignment, ra);
        owner.budget.used -= bytes.len;
    }
};

/// The budgeted allocators of one call. A call takes its context from `enter`
/// and must keep this guard at the same address while it runs.
const Guard = struct {
    budget: DecodeBudget = .{ .used = 0, .limit = 0 },
    output: BudgetAllocator = undefined,
    work: BudgetAllocator = undefined,

    fn enter(guard: *Guard, ctx: Context, batch: *const Batch) Error!Context {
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

fn lowMask(len: usize) u64 {
    return if (len >= 64) std.math.maxInt(u64) else (@as(u64, 1) << @intCast(len)) - 1;
}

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

/// Writes BYTE_STREAM_SPLIT values into the slots of `region`. Lane `b` of
/// the page is the `total` bytes at `b * total`, and this step's present values
/// start at `base` within each lane. Each lane is read in order and written
/// at stride `width`; a null slot takes zero bytes.
fn splitStreams(comptime width: usize, region: []u8, body: []const u8, total: usize, base: usize, present: usize, validity: ?BitRange) void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    if (validity) |range| {
        // Slot by slot: each slot reads the next value of every lane, or
        // keeps none of them. The index stops at the last present value,
        // so a null slot reads a value it then clears.
        if (present == 0) return @memset(region, 0);
        var k: usize = 0;
        for (out, 0..) |*slot, i| {
            const bit: u8 = @intFromBool(range.get(i));
            const keep = @as(u8, 0) -% bit;
            const at = base + @min(k, present - 1);
            inline for (0..width) |lane| slot[lane] = body[lane * total + at] & keep;
            k += bit;
        }
    } else {
        for (0..width) |lane| {
            const stream = body[lane * total + base ..][0..present];
            for (out, stream) |*slot, byte| slot[lane] = byte;
        }
    }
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

/// Returns the bytes after a 4-byte little-endian length prefix and
/// advances `pos` past them.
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
    while (i < out.len) {
        const take = @min(64, out.len - i);
        const mask = lowMask(take);
        const word = bits.load64(validity.bits, validity.start + i) & mask;
        if (word == mask) {
            @memcpy(out[i..][0..take], in[k..][0..take]);
            k += take;
        } else if (word == 0) {
            @memset(out[i..][0..take], @as(Slot, @splat(0)));
        } else {
            var w = word;
            for (out[i..][0..take]) |*slot| {
                if (w & 1 == 1) {
                    slot.* = in[k];
                    k += 1;
                } else {
                    slot.* = @splat(0);
                }
                w >>= 1;
            }
        }
        i += take;
    }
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

/// Gathers the dictionary entries of the next `present` values into the slots
/// of `region`, which holds one slot of `width` bytes per value slot.
fn gatherDictionary(step: Step, region: []u8, width: usize, present: usize, validity: ?BitRange) Error!void {
    const ctx = step.ctx;
    if (present == 0) return @memset(region, 0);
    if (ctx.scratch.dict_count == 0) return error.CorruptPage;
    // The gathers read up to `dictionary.WINDOW` bytes past an entry's start, so they take the spare capacity too.
    try ctx.scratch.dict_values.ensureUnusedCapacity(ctx.scratch_allocator, dictionary.WINDOW);
    const dict = ctx.scratch.dict_values.allocatedSlice();
    const count = ctx.scratch.dict_count;
    switch (width) {
        4 => try gatherFixed(4, step, region, dict, count, present, validity),
        7 => try gatherFixed(7, step, region, dict, count, present, validity),
        8 => try gatherFixed(8, step, region, dict, count, present, validity),
        12 => try gatherFixed(12, step, region, dict, count, present, validity),
        else => {
            const indices = try dictionaryIndices(step, present);
            if (dictionary.maxIndex(indices) >= count) return error.CorruptPage;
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

/// Indices decoded per call of the index decoder. The gather reads them from a
/// stack buffer of this size, so no array of the step's indices is built.
const BLOCK = dictionary.BLOCK;

/// Gathers the dictionary entries of `width` bytes for `present` indices into
/// the slots of `region`, one validity word (64 slots) at a time.
fn gatherChunks(comptime width: usize, region: []u8, dict: []const u8, dict_count: usize, decoder: *rle.Decoder, present: usize, validity: ?BitRange) Error!void {
    const Slot = [width]u8;
    const Word = @Int(.unsigned, width * 8);
    const zero: Slot = @splat(0);
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    const entries: [*]const Slot = @ptrCast(dict.ptr);
    // Decoded indices are buf[pos..have]. Every index stored in `buf` was
    // checked against `dict_count`. The slot at `have` is kept at zero, so the
    // branch-free gather below may read it; no other slot is read before it is
    // written, so the buffer is not zeroed on each call.
    var buf: [BLOCK + 1]u32 = undefined;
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
            const block = @min(BLOCK - have, undecoded);
            try decoder.decode(u32, buf[have..][0..block]);
            if (dictionary.maxIndex(buf[have..][0..block]) >= dict_count) return error.CorruptPage;
            have += block;
            buf[have] = 0;
            undecoded -= block;
            if (have < n) return error.CorruptPage;
        }
        const chunk = out[i..][0..take];
        if (mask == full) {
            for (chunk, buf[pos..][0..take]) |*slot, index| slot.* = entries[index];
        } else if (mask == 0) {
            @memset(chunk, zero);
        } else {
            // Branch-free: every slot reads its entry, and a null slot keeps
            // none of its bytes.
            var k: usize = pos;
            var w = mask;
            for (chunk) |*slot| {
                const keep: Word = @as(Word, 0) -% @as(Word, @intCast(w & 1));
                const entry: Word = @bitCast(entries[buf[k]]);
                slot.* = @bitCast(entry & keep);
                k += @intCast(w & 1);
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
fn gatherDense(comptime width: usize, region: []u8, dict: []const u8, dict_count: usize, decoder: *rle.Decoder, present: usize) Error!void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0..present];
    const entries: [*]const Slot = @ptrCast(dict.ptr);
    // A 7-byte entry is moved as one 8-byte word, which writes the first byte of the
    // next slot: that slot is written after it, so the byte is overwritten. The
    // column's last slot has no next slot, so it takes the exact 7-byte copy.
    const word_moves = width == 7 and dict.len > dict_count * width;
    var buf: [BLOCK]u32 = undefined;
    var i: usize = 0;
    while (i < present) {
        if (try decoder.takeRepeated(present - i)) |run| {
            if (run.value >= dict_count) return error.CorruptPage;
            fillSlots(width, out[i..][0..run.count], entries[run.value]);
            i += run.count;
        } else {
            const take = @min(BLOCK, present - i);
            try decoder.decode(u32, buf[0..take]);
            if (dictionary.maxIndex(buf[0..take]) >= dict_count) return error.CorruptPage;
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
/// the previous slot ends.
fn expandEnds(ends: []u32, present: usize, previous_end: u32, validity: BitRange) void {
    var dense = present;
    var i = validity.len;
    while (i > 0) {
        i -= 1;
        if (validity.get(i)) {
            dense -= 1;
            ends[i] = ends[dense];
        } else {
            ends[i] = if (dense > 0) ends[dense - 1] else previous_end;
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

fn checkLevels(levels: []const u16, max_level: u16) Error!void {
    for (levels) |level| {
        if (level > max_level) return error.CorruptPage;
    }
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
    try scratch.dict_values.ensureTotalCapacityPrecise(allocator, total);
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

test "[failure] - [dictionary page]: rejects impossible entry counts before allocating offsets" {
    // A dictionary header declares three PLAIN byte arrays in an empty payload.
    const bytes = [_]u8{ 0x15, 4, 0x15, 0, 0x15, 0, 0x4c, 0x15, 6, 0x15, 0, 0, 0 };
    var batch: Batch = .{};
    defer batch.deinit(std.testing.allocator);
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    try std.testing.expectError(error.CorruptPage, decodeChunk(std.testing.allocator, std.testing.failing_allocator, &scratch, .{
        .bytes = &bytes,
        .codec = .uncompressed,
        .num_values = 1,
        .column = .{
            .node = 0,
            .path = &.{"x"},
            .physical_type = .byte_array,
            .type_length = 0,
            .max_definition_level = 0,
            .max_repetition_level = 0,
            .element_definition_level = 0,
        },
    }, .dense, .{}, &batch));
}

test "[failure] - [compression]: rejects unavailable codecs before allocating page output" {
    // V1 data page: one required INT32, four uncompressed bytes, empty payload.
    const bytes = [_]u8{ 0x15, 0, 0x15, 8, 0x15, 0, 0x2c, 0x15, 2, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0 };
    var batch: Batch = .{};
    defer batch.deinit(std.testing.allocator);
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    try std.testing.expectError(error.UnsupportedCompression, decodeChunk(std.testing.allocator, std.testing.failing_allocator, &scratch, .{
        .bytes = &bytes,
        .codec = .lzo,
        .num_values = 1,
        .column = .{
            .node = 0,
            .path = &.{"x"},
            .physical_type = .int32,
            .type_length = 0,
            .max_definition_level = 0,
            .max_repetition_level = 0,
            .element_definition_level = 0,
        },
    }, .dense, .{}, &batch));
}

test "[unit] - [compression]: decodes a Brotli page under a small decode budget" {
    // V1 data page: one required INT32 whose 4-byte value is a 13-byte Brotli stream of "abab".
    const stream = [_]u8{ 0x62, 0x00, 0x00, 0x00, 0x54, 0x98, 0x58, 0x01, 0x02, 0x49, 0x01, 0x50, 0x07 };
    const header = [_]u8{ 0x15, 0, 0x15, 8, 0x15, 26, 0x2c, 0x15, 2, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0 };
    const bytes = header ++ stream;
    const chunk: Chunk = .{
        .bytes = &bytes,
        .codec = .brotli,
        .num_values = 1,
        .column = .{
            .node = 0,
            .path = &.{"x"},
            .physical_type = .int32,
            .type_length = 0,
            .max_definition_level = 0,
            .max_repetition_level = 0,
            .element_definition_level = 0,
        },
    };
    // libbrotlidec allocates the stream's prefix tables outside the budget,
    // so a 2 KiB budget covers the page's own buffers.
    var batch: Batch = .{};
    defer batch.deinit(std.testing.allocator);
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    try decodeChunk(std.testing.allocator, std.testing.allocator, &scratch, chunk, .dense, .{ .max_decode_bytes = 2048 }, &batch);
    try std.testing.expectEqualSlices(u8, "abab", batch.value_bytes.items);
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

test "[unit] - [compression]: a Snappy page body keeps capacity for the page alone" {
    // V1 data page: one required INT32 whose 4-byte value is a 6-byte Snappy block of "abab".
    const stream = [_]u8{ 4, 0x0c, 'a', 'b', 'a', 'b' };
    const header = [_]u8{ 0x15, 0, 0x15, 8, 0x15, 12, 0x2c, 0x15, 2, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0 };
    const bytes = header ++ stream;
    var batch: Batch = .{};
    defer batch.deinit(std.testing.allocator);
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    try decodeChunk(std.testing.allocator, std.testing.allocator, &scratch, .{
        .bytes = &bytes,
        .codec = .snappy,
        .num_values = 1,
        .column = .{
            .node = 0,
            .path = &.{"x"},
            .physical_type = .int32,
            .type_length = 0,
            .max_definition_level = 0,
            .max_repetition_level = 0,
            .element_definition_level = 0,
        },
    }, .dense, .{}, &batch);
    try std.testing.expectEqualSlices(u8, "abab", batch.value_bytes.items);
    // The body is sized to its page, not to the growth `resize` would allow.
    try std.testing.expectEqual(@as(usize, 4), scratch.decompressed.capacity);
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
    var batch: Batch = .{};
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

/// Appends `values` as RLE/bit-packed hybrid runs of `width` bits. A run of
/// eight or more equal values becomes an RLE run at a group boundary; the
/// other values are packed in groups of eight, and the last group is padded.
fn encodeHybridForTest(gpa: std.mem.Allocator, out: *std.ArrayList(u8), values: []const u32, width: u8) !void {
    var pending: std.ArrayList(u32) = .empty;
    defer pending.deinit(gpa);
    var i: usize = 0;
    while (i < values.len) {
        var run: usize = 1;
        while (i + run < values.len and values[i + run] == values[i]) run += 1;
        if (run >= 8 and pending.items.len % 8 == 0) {
            try packGroupsForTest(gpa, out, pending.items, width);
            pending.clearRetainingCapacity();
            var header: u64 = @as(u64, run) << 1;
            while (header >= 0x80) : (header >>= 7) try out.append(gpa, @as(u8, @truncate(header)) | 0x80);
            try out.append(gpa, @truncate(header));
            for (0..(@as(usize, width) + 7) / 8) |b| try out.append(gpa, @truncate(values[i] >> @intCast(8 * b)));
            i += run;
        } else {
            try pending.append(gpa, values[i]);
            i += 1;
        }
    }
    try packGroupsForTest(gpa, out, pending.items, width);
}

fn packGroupsForTest(gpa: std.mem.Allocator, out: *std.ArrayList(u8), values: []const u32, width: u8) !void {
    if (values.len == 0) return;
    const groups = (values.len + 7) / 8;
    var header: u64 = (@as(u64, groups) << 1) | 1;
    while (header >= 0x80) : (header >>= 7) try out.append(gpa, @as(u8, @truncate(header)) | 0x80);
    try out.append(gpa, @truncate(header));
    var acc: u64 = 0;
    var nbits: u6 = 0;
    for (0..groups * 8) |index| {
        const value: u64 = if (index < values.len) values[index] else 0;
        acc |= (value & ((@as(u64, 1) << @intCast(width)) - 1)) << nbits;
        nbits += @intCast(width);
        while (nbits >= 8) {
            try out.append(gpa, @truncate(acc));
            acc >>= 8;
            nbits -= 8;
        }
    }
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
        const index_width: u8 = random.intRangeAtMost(u8, 1, rle.MAX_BIT_WIDTH);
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
        var encoded: std.ArrayList(u8) = .empty;
        defer encoded.deinit(gpa);
        try encodeHybridForTest(gpa, &encoded, indices, index_width);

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
        var decoder = try rle.Decoder.init(encoded.items, index_width);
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

// Dictionary output: the window holds indices and a dictionary of the entries
// its values use. The pages below are a dictionary "ab", "", "cde"; an
// RLE_DICTIONARY page of four rows with a null in the third; and a PLAIN page
// of "x" and "yz" that falls back in the same chunk.

test "[failure] - [data page]: a PLAIN value section with bytes past its values is corrupt" {
    // A required INT32 v1 page of two values with one byte past them: type
    // DATA_PAGE, sizes 9, num_values 2, PLAIN values, RLE levels.
    const bytes = [_]u8{ 0x15, 0x00, 0x15, 0x12, 0x15, 0x12, 0x2c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 1, 0, 0, 0, 2, 0, 0, 0, 9 };
    var batch: Batch = .{};
    defer batch.deinit(std.testing.allocator);
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    try std.testing.expectError(error.CorruptPage, decodeChunk(std.testing.allocator, std.testing.failing_allocator, &scratch, .{
        .bytes = &bytes,
        .codec = .uncompressed,
        .num_values = 2,
        .column = .{
            .node = 0,
            .path = &.{"x"},
            .physical_type = .int32,
            .type_length = 0,
            .max_definition_level = 0,
            .max_repetition_level = 0,
            .element_definition_level = 0,
        },
    }, .dense, .{}, &batch));
}

test "[unit] - [decode]: dense dictionary gather fills runs and decodes packed blocks" {
    // Bit width 2: an RLE run of ten 2s, then one bit-packed group
    // 0,1,2,0,1,2,0,1 of which the first two values are taken.
    const body = [_]u8{ 20, 2, 3, 0x24, 0x49 };
    const dict = [_]u32{ 10, 20, 30 };
    const expected = @as([10]u32, @splat(30)) ++ [_]u32{ 10, 20 };
    var region: [48]u8 align(4) = undefined;
    var decoder = try rle.Decoder.init(&body, 2);
    try gatherDense(4, &region, std.mem.sliceAsBytes(&dict), dict.len, &decoder, expected.len);
    try std.testing.expectEqualSlices(u32, &expected, std.mem.bytesAsSlice(u32, &region));

    const wide = [_]u64{ 7, 8, 9 };
    const wide_expected = @as([10]u64, @splat(9)) ++ [_]u64{ 7, 8 };
    var wide_region: [96]u8 align(8) = undefined;
    var wide_decoder = try rle.Decoder.init(&body, 2);
    try gatherDense(8, &wide_region, std.mem.sliceAsBytes(&wide), wide.len, &wide_decoder, wide_expected.len);
    try std.testing.expectEqualSlices(u64, &wide_expected, std.mem.bytesAsSlice(u64, &wide_region));

    // The run's index 2 is past a two-entry dictionary.
    var short = try rle.Decoder.init(&body, 2);
    try std.testing.expectError(error.CorruptPage, gatherDense(4, &region, std.mem.sliceAsBytes(dict[0..2]), 2, &short, expected.len));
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
        var packed_decoder = try rle.Decoder.init(&packed_indices, 8);
        try gatherDense(7, &region, dict, 3, &packed_decoder, packed_values.len);
        for (packed_values, 0..) |index, slot| try std.testing.expectEqualSlices(u8, entries[index * 7 ..][0..7], region[slot * 7 ..][0..7]);

        var run_decoder = try rle.Decoder.init(&run, 8);
        try gatherDense(7, &region, dict, 3, &run_decoder, 10);
        for (0..10) |slot| try std.testing.expectEqualSlices(u8, entries[14..21], region[slot * 7 ..][0..7]);
    }
}

const dictionary_test_column: metadata.Column = .{ .node = 0, .path = &.{"s"}, .physical_type = .byte_array, .type_length = 0, .max_definition_level = 1, .max_repetition_level = 0, .element_definition_level = 0 };
const dictionary_test_required: metadata.Column = .{ .node = 0, .path = &.{"s"}, .physical_type = .byte_array, .type_length = 0, .max_definition_level = 0, .max_repetition_level = 0, .element_definition_level = 0 };

const dictionary_test_dict_body = [_]u8{ 2, 0, 0, 0, 'a', 'b', 0, 0, 0, 0, 3, 0, 0, 0, 'c', 'd', 'e' };
const dictionary_test_dict_header: page.Header = .{ .page_type = .dictionary_page, .uncompressed_size = 17, .compressed_size = 17, .dictionary = .{ .num_values = 3, .encoding = .plain } };
// Definition levels 1, 1, 0, 1 (runs of two 1s, one 0, one 1), then bit width 2 and
// one bit-packed group of indices 0, 2, 1.
const dictionary_test_rle_body = [_]u8{ 6, 0, 0, 0, 4, 1, 2, 0, 2, 1, 2, 3, 24, 0 };
const dictionary_test_rle_header: page.Header = .{ .page_type = .data_page, .uncompressed_size = 14, .compressed_size = 14, .data = .{ .num_values = 4, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
// Definition levels 1, 1, then "x" and "yz" as PLAIN values.
const dictionary_test_plain_body = [_]u8{ 2, 0, 0, 0, 4, 1, 1, 0, 0, 0, 'x', 2, 0, 0, 0, 'y', 'z' };
const dictionary_test_plain_header: page.Header = .{ .page_type = .data_page, .uncompressed_size = 17, .compressed_size = 17, .data = .{ .num_values = 2, .encoding = .plain, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };

/// Decodes the dictionary test pages into `batch`, which must be a dictionary
/// window, `step` entries at a time.
fn decodeDictionaryTestPages(allocator: std.mem.Allocator, scratch: *Scratch, batch: *Batch, step: usize) Error!void {
    setColumn(batch, dictionary_test_column, .spaced);
    const ctx: Context = .{ .allocator = allocator, .scratch_allocator = allocator, .scratch = scratch, .column = dictionary_test_column, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    try decodeDictionaryTestPage(ctx, batch, dictionary_test_rle_header, &dictionary_test_rle_body, step);
    try decodeDictionaryTestPage(ctx, batch, dictionary_test_plain_header, &dictionary_test_plain_body, step);
}

fn decodeDictionaryTestPage(ctx: Context, batch: *Batch, header: page.Header, body: []const u8, step: usize) Error!void {
    var cursor: Cursor = .{};
    const count = try startDataPage(ctx, batch, &cursor, .{ .header = header, .payload = body, .offset = 0 });
    var left = count;
    while (left > 0) {
        const n = @min(step, left);
        try decodeEntries(ctx, batch, &cursor, n, false);
        left -= n;
    }
    try finishDataPage(&cursor);
}

fn expectDictionaryTestWindow(batch: *const Batch) !void {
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

test "[unit] - [dictionary output]: one window dictionary holds dictionary and PLAIN pages" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: Batch = .{ .dictionary = true };
    defer batch.deinit(gpa);
    try decodeDictionaryTestPages(gpa, &scratch, &batch, 6);
    try expectDictionaryTestWindow(&batch);
}

test "[unit] - [dictionary output]: batch boundaries inside a page decode the same window" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: Batch = .{ .dictionary = true };
    defer batch.deinit(gpa);
    try decodeDictionaryTestPages(gpa, &scratch, &batch, 1);
    try expectDictionaryTestWindow(&batch);
}

test "[unit] - [dictionary output]: an all-null page references no entry" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: Batch = .{ .dictionary = true };
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_column, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_column, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    // Definition level 0 for three rows: one RLE run, and no values.
    const body = [_]u8{ 2, 0, 0, 0, 6, 0 };
    const header: page.Header = .{ .page_type = .data_page, .uncompressed_size = body.len, .compressed_size = body.len, .data = .{ .num_values = 3, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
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
    var batch: Batch = .{ .dictionary = true };
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_column, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_column, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    // Definition level 0 for three rows, then the index bit width 204 with no index bits.
    const body = [_]u8{ 2, 0, 0, 0, 6, 0, 204 };
    const header: page.Header = .{ .page_type = .data_page, .uncompressed_size = body.len, .compressed_size = body.len, .data = .{ .num_values = 3, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try std.testing.expectError(error.CorruptPage, decodeDictionaryTestPage(ctx, &batch, header, &body, 3));
}

test "[failure] - [pages]: an uncompressed page whose header gives another size is corrupt" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: Batch = .{ .dictionary = true };
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_column, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_column, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    // Definition level 0 for three rows: a valid body, one byte shorter than its header says.
    const body = [_]u8{ 2, 0, 0, 0, 6, 0 };
    const v1: page.Header = .{ .page_type = .data_page, .uncompressed_size = body.len + 1, .compressed_size = body.len, .data = .{ .num_values = 3, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try std.testing.expectError(error.CorruptPage, decodeDictionaryTestPage(ctx, &batch, v1, &body, 3));
    // A v2 page stores its levels apart; an unflagged values section must also match.
    const levels = [_]u8{ 6, 0 };
    const v2: page.Header = .{ .page_type = .data_page_v2, .uncompressed_size = levels.len + 1, .compressed_size = levels.len, .data_v2 = .{ .num_values = 3, .num_nulls = 3, .num_rows = 3, .encoding = .rle_dictionary, .definition_levels_byte_length = levels.len, .repetition_levels_byte_length = 0, .is_compressed = false } };
    try std.testing.expectError(error.CorruptPage, decodeDictionaryTestPage(ctx, &batch, v2, &levels, 3));
}

test "[unit] - [dictionary output]: a new chunk dictionary replaces the previous mapping" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: Batch = .{ .dictionary = true };
    defer batch.deinit(gpa);
    try decodeDictionaryTestPages(gpa, &scratch, &batch, 6);
    // A new chunk whose only entry is "q", referenced by index 0, must not reuse
    // the entries mapped by the previous chunk.
    batch.clear();
    scratch.dict_count = 0;
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_required, .compression = .uncompressed, .options = .{} };
    const dict_body = [_]u8{ 1, 0, 0, 0, 'q' };
    const dict_header: page.Header = .{ .page_type = .dictionary_page, .uncompressed_size = 5, .compressed_size = 5, .dictionary = .{ .num_values = 1, .encoding = .plain } };
    try decodeDictionary(ctx, &batch, dict_header, &dict_body);
    // Bit width 1, one RLE run of two 0s.
    const body = [_]u8{ 1, 4, 0 };
    const header: page.Header = .{ .page_type = .data_page, .uncompressed_size = 3, .compressed_size = 3, .data = .{ .num_values = 2, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try decodeDictionaryTestPage(ctx, &batch, header, &body, 2);
    try std.testing.expectEqualSlices(u32, &.{ 0, 0 }, batch.dictionaryIndices());
    try std.testing.expectEqualStrings("q", batch.bytes.items);
}

test "[failure] - [dictionary output]: an index past the chunk dictionary is corrupt" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: Batch = .{ .dictionary = true };
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_required, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_required, .compression = .uncompressed, .options = .{} };
    const dict_body = [_]u8{ 2, 0, 0, 0, 'a', 'b' };
    const dict_header: page.Header = .{ .page_type = .dictionary_page, .uncompressed_size = 6, .compressed_size = 6, .dictionary = .{ .num_values = 1, .encoding = .plain } };
    try decodeDictionary(ctx, &batch, dict_header, &dict_body);
    // Bit width 2, one RLE run of a single index 3, past a one-entry dictionary.
    const body = [_]u8{ 2, 2, 3 };
    const header: page.Header = .{ .page_type = .data_page, .uncompressed_size = 3, .compressed_size = 3, .data = .{ .num_values = 1, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try std.testing.expectError(error.CorruptPage, decodeDictionaryTestPage(ctx, &batch, header, &body, 1));
}

fn decodeDictionaryWindowFixture(allocator: std.mem.Allocator) !void {
    var scratch: Scratch = .{};
    defer scratch.deinit(allocator);
    var batch: Batch = .{ .dictionary = true };
    defer batch.deinit(allocator);
    try decodeDictionaryTestPages(allocator, &scratch, &batch, 3);
}

test "[failure] - [dictionary output]: the window survives every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, decodeDictionaryWindowFixture, .{});
}

test "[unit] - [dictionary page]: a compressed byte-array dictionary keeps its entries, not the page body" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: Batch = .{};
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_required, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_required, .compression = .snappy, .options = .{} };
    // The dictionary "ab", "", "cde" as one Snappy literal of its 17 bytes.
    const stream = [_]u8{ 17, 16 << 2 } ++ dictionary_test_dict_body;
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &stream);
    try std.testing.expectEqualStrings("abcde", scratch.dict_values.items);
    try std.testing.expectEqualSlices(u32, &.{ 2, 2, 5 }, scratch.dict_ends.items);
    try std.testing.expect(scratch.dict_values.capacity < dictionary_test_dict_body.len);
}

test "[unit] - [dictionary page]: an uncompressed byte-array dictionary is copied to its own size" {
    const gpa = std.testing.allocator;
    var scratch: Scratch = .{};
    defer scratch.deinit(gpa);
    var batch: Batch = .{};
    defer batch.deinit(gpa);
    setColumn(&batch, dictionary_test_required, .spaced);
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_required, .compression = .uncompressed, .options = .{} };
    try decodeDictionary(ctx, &batch, dictionary_test_dict_header, &dictionary_test_dict_body);
    try std.testing.expectEqualStrings("abcde", scratch.dict_values.items);
    try std.testing.expectEqual(@as(usize, 5), scratch.dict_values.capacity);
}
