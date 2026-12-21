//! Decodes the pages of a column chunk into a `ColumnChunk`: the steps of a page, their kernels,
//! and the `PageReader` that every read goes through, that of a whole chunk too. Internal.
//!
//! A page decodes in steps, so a leaf holds the values that its caller asked for and not those of a
//! whole page. `startDataPage` checks a page and sets a `Cursor` to its first entry, and
//! `decodeEntries` appends the next ones to the batch. Not even the body of a large Snappy page is
//! held whole: it is read through a window. The dictionary stays in `Scratch` for the chunk.
//!
//! A `PageReader` borrows its reader and keeps the buffers of its chunk from page to page. What one
//! call alone needs is in `Shared`, which comes with the limits of each call, so that the leaves of
//! a stream use one set of buffers and one budget.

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

const DecodeBuffer = std.array_list.Aligned(u8, .@"16");

const DictSlot = struct { index: u32 = 0, stamp: u32 = 0 };

pub const Shared = struct {
    codec: codec.Scratch = .{},
    header: std.ArrayList(u8) = .empty,
    stored: std.ArrayList(u8) = .empty,
    ahead: ReadAhead = .{},
    indices: std.ArrayList(u32) = .empty,
    levels: std.ArrayList(u16) = .empty,
    bitmap: std.ArrayList(u8) = .empty,
    temp_bytes: std.ArrayList(u8) = .empty,
    temp_ends: std.ArrayList(u32) = .empty,

    pub fn deinit(shared: *Shared, allocator: std.mem.Allocator) void {
        shared.codec.deinit();
        inline for (.{ &shared.header, &shared.stored, &shared.ahead.bytes, &shared.indices, &shared.levels, &shared.bitmap, &shared.temp_bytes, &shared.temp_ends }) |list| list.deinit(allocator);
        shared.* = undefined;
    }

    pub fn heldBytes(shared: *const Shared) usize {
        return capacityOf(.{ shared.indices, shared.levels, shared.bitmap, shared.temp_bytes, shared.temp_ends });
    }
};

const ReadAhead = struct {
    bytes: std.ArrayList(u8) = .empty,
    start: u64 = 0,

    const size = 16 * 1024;

    fn at(ahead: *const ReadAhead, offset: u64) []const u8 {
        if (offset < ahead.start or offset - ahead.start >= ahead.bytes.items.len) return &.{};
        return ahead.bytes.items[@intCast(offset - ahead.start)..];
    }
};

pub const Scratch = struct {
    decompressed: DecodeBuffer = .empty,
    level_bytes: std.ArrayList(u8) = .empty,
    slides: bool = false,
    dict_values: DecodeBuffer = .empty,
    vector: DecodeBuffer = .empty,
    dict_ends: std.ArrayList(u32) = .empty,
    dict_count: usize = 0,
    dict_map: std.ArrayList(DictSlot) = .empty,
    dict_generation: u32 = 1,
    previous: std.ArrayList(u8) = .empty,

    pub fn deinit(scratch: *Scratch, allocator: std.mem.Allocator) void {
        inline for (.{ &scratch.decompressed, &scratch.level_bytes, &scratch.dict_values, &scratch.vector, &scratch.dict_ends, &scratch.dict_map, &scratch.previous }) |list| list.deinit(allocator);
        scratch.* = undefined;
    }

    pub fn renumberDictionary(scratch: *Scratch) void {
        scratch.dict_generation +%= 1;
        if (scratch.dict_generation == 0) {
            @memset(scratch.dict_map.items, .{});
            scratch.dict_generation = 1;
        }
    }
};

fn capacityOf(lists: anytype) usize {
    var total: usize = 0;
    inline for (lists) |list| total += list.capacity * @sizeOf(std.meta.Elem(@TypeOf(list.items)));
    return total;
}

pub fn batchBytes(batch: *const ColumnChunk) usize {
    return capacityOf(.{ batch.validity_bits, batch.value_bytes, batch.offsets, batch.bytes, batch.dict_offsets, batch.def_levels, batch.rep_levels });
}

const Reading = enum { held, streamed, windowed };

const Context = struct {
    allocator: std.mem.Allocator,
    scratch_allocator: std.mem.Allocator,
    scratch: *Scratch,
    shared: *Shared,
    column: Column,
    compression: metadata.Codec,
    borrow_values: bool = false,
    reading: Reading = .held,
    stored: ?snappy.Source = null,
};

const Levels = union(enum) {
    none,
    rle: encodings.RleDecoder,
    msb: encodings.MsbDecoder,

    fn ofRuns(section: []const u8, max_level: u16, entries: usize) Error!Levels {
        const width = encodings.bitWidth(max_level);
        try encodings.checkCount(section, width, entries);
        return .{ .rle = try .init(section, width) };
    }

    fn decode(levels: *Levels, out: []u16, max_level: u16) Error!void {
        switch (levels.*) {
            .none => return error.CorruptPage,
            inline .rle, .msb => |*decoder| try decoder.decode(u16, out),
        }
        if (bits.largest(u16, out) > max_level) return error.CorruptPage;
    }
};

const Cursor = struct {
    left: usize = 0,
    encoding: metadata.Encoding = .plain,
    rep: Levels = .none,
    def: Levels = .none,
    body: []const u8 = &.{},
    pos: usize = 0,
    plain_bits: bool = false,
    has_lengths: bool = false,
    present_done: usize = 0,
    present_total: usize = 0,
    indices: ?encodings.RleDecoder = null,
    values: encodings.DeltaDecoder = .{ .src = &.{} },
    lengths: encodings.DeltaDecoder = .{ .src = &.{} },
    prefixes: encodings.DeltaDecoder = .{ .src = &.{} },
    alp: encodings.AlpDecoder = .{},
    vector_pos: usize = 0,
    data_pos: usize = 0,
    window: ?snappy.Window = null,
    values_at: usize = 0,
};

const window_from = 128 * 1024;

const window_step = 4096;

fn readsWindow(column: Column, header: metadata.PageHeader) bool {
    if (header.uncompressed_size < window_from) return false;
    const info = header.data orelse return false;
    if (header.page_type != .data_page or column.physical_type == .boolean) return false;
    if (column.max_repetition_level > 0 and info.repetition_level_encoding != .rle) return false;
    if (column.max_definition_level > 0 and info.definition_level_encoding != .rle) return false;
    return switch (info.encoding) {
        .plain, .plain_dictionary, .rle_dictionary => true,
        else => false,
    };
}

const Step = struct {
    ctx: Context,
    batch: *ColumnChunk,
    cursor: *Cursor,
};

const Counts = struct {
    present: usize,
    slots: usize,
};

const count_step = 4096;

const length_size = 4;

fn reserveChunk(ctx: Context, batch: *ColumnChunk, entries: usize) Error!void {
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
            const width = widthOf(ctx.column) orelse return error.UnsupportedPhysicalType;
            const len = std.math.mul(usize, entries, width) catch return error.ChunkTooLarge;
            try batch.value_bytes.ensureTotalCapacity(allocator, len);
        },
    }
    if (batch.max_definition_level > 1 or batch.max_repetition_level > 0) try batch.def_levels.ensureTotalCapacity(allocator, entries);
    if (batch.max_repetition_level > 0) try batch.rep_levels.ensureTotalCapacity(allocator, entries);
}

fn checkTrailingPage(header: metadata.PageHeader) Error!void {
    switch (header.page_type) {
        .index_page => {},
        .data_page, .data_page_v2 => if (header.valueCount() != 0) return error.CorruptPage,
        else => return error.CorruptPage,
    }
}

fn setColumn(batch: *ColumnChunk, column: Column, layout: Layout) void {
    batch.physical_type = column.physical_type;
    batch.type_length = if (column.physical_type == .fixed_len_byte_array) @intCast(column.type_length) else 0;
    batch.max_definition_level = column.max_definition_level;
    batch.max_repetition_level = column.max_repetition_level;
    batch.element_definition_level = column.element_definition_level;
    batch.layout = layout;
}

const fastparquet_padding: [8]u8 = @splat(0);

fn finishDataPage(step: Step) Error!void {
    const cursor = step.cursor;
    if (cursor.window) |*window| {
        if (window.end < window.size) try keepLent(step);
        const one_more = fastparquet_padding.len + 1;
        if (cursor.encoding == .plain) try moveWindow(step, cursor.pos, one_more);
    }
    try checkEnd(cursor);
    if (cursor.window) |*window| try window.finish(step.ctx.scratch_allocator, &step.ctx.scratch.decompressed, step.ctx.stored.?);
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
        .alp => {
            if (cursor.alp.done != cursor.present_done) return error.CorruptPage;
            try cursor.alp.finish();
        },
        .plain => {
            const used = if (cursor.plain_bits) (cursor.pos + 7) / 8 else cursor.pos;
            if (used > cursor.body.len or !isPadding(cursor.body[used..])) return error.CorruptPage;
        },
        else => {},
    }
}

fn isPadding(rest: []const u8) bool {
    return rest.len == 0 or std.mem.eql(u8, rest, &fastparquet_padding);
}

fn decodeDictionary(ctx: Context, header: metadata.PageHeader, payload: []const u8, dictionary_output: bool) Error!void {
    const info = header.dictionary orelse return error.CorruptPage;
    const physical = ctx.column.physical_type;
    if ((info.encoding != .plain and info.encoding != .plain_dictionary) or physical == .boolean) return error.UnsupportedEncoding;
    const count: usize = info.num_values;
    if (physical == .byte_array and count > header.uncompressed_size / 4) return error.CorruptPage;
    const scratch = ctx.scratch;
    const values = &scratch.dict_values;
    scratch.dict_count = 0;
    values.clearRetainingCapacity();
    const body = try decompress(ctx, payload, header.uncompressed_size, values, encodings.copy_window);
    if (ctx.compression == .uncompressed) {
        try takeRoom(ctx.scratch_allocator, values, body.len + encodings.copy_window);
        values.appendSliceAssumeCapacity(body);
    }
    if (physical == .byte_array) {
        try takeRoom(ctx.scratch_allocator, &scratch.dict_ends, count);
        scratch.dict_ends.items.len = count;
        values.items.len = try compactByteArrays(values.items, scratch.dict_ends.items);
        if (dictionary_output) {
            try scratch.dict_map.resize(ctx.scratch_allocator, count);
            @memset(scratch.dict_map.items, .{});
            scratch.dict_generation = 1;
        }
    } else {
        const width = widthOf(ctx.column) orelse return error.UnsupportedPhysicalType;
        const len = std.math.mul(usize, count, width) catch return error.CorruptPage;
        if (len > values.items.len) return error.CorruptPage;
        if (physical == .fixed_len_byte_array and holdsLengths(values.items, count, width)) {
            try dropLengths(values.items[0..len], values.items, width);
        } else if (!isPadding(values.items[len..])) return error.CorruptPage;
        values.items.len = len;
    }
    scratch.dict_count = count;
}

fn startDataPage(ctx: Context, cursor: *Cursor, header: metadata.PageHeader, payload: []const u8) Error!void {
    const column = ctx.column;
    const buffer = &ctx.scratch.decompressed;
    cursor.* = .{};
    ctx.scratch.previous.clearRetainingCapacity();
    switch (header.page_type) {
        .data_page => {
            const info = header.data orelse return error.CorruptPage;
            const n: usize = info.num_values;
            try checkEncoding(column.physical_type, info.encoding);
            const body = if (ctx.reading == .windowed) try startWindow(ctx, cursor, header) else try decompress(ctx, payload, header.uncompressed_size, buffer, 0);
            var pos: usize = 0;
            if (column.max_repetition_level > 0) cursor.rep = try levelsSection(body, &pos, info.repetition_level_encoding, column.max_repetition_level, n);
            if (column.max_definition_level > 0) cursor.def = try levelsSection(body, &pos, info.definition_level_encoding, column.max_definition_level, n);
            cursor.left = n;
            if (cursor.window) |*window| {
                cursor.values_at = pos;
                try window.reach(ctx.scratch_allocator, buffer, ctx.stored.?, pos, length_size);
                try beginValues(ctx, cursor, window.held(buffer, pos), info.encoding);
            } else try beginValues(ctx, cursor, body[pos..], info.encoding);
        },
        .data_page_v2 => {
            const info = header.data_v2 orelse return error.CorruptPage;
            const n: usize = info.num_values;
            try checkEncoding(column.physical_type, info.encoding);
            const rep_len: usize = info.repetition_levels_byte_length;
            const def_len: usize = info.definition_levels_byte_length;
            const levels_len = rep_len + def_len;
            if (levels_len > payload.len or levels_len > header.uncompressed_size) return error.CorruptPage;
            if (column.max_repetition_level > 0) cursor.rep = try .ofRuns(payload[0..rep_len], column.max_repetition_level, n);
            if (column.max_definition_level > 0) cursor.def = try .ofRuns(payload[rep_len..][0..def_len], column.max_definition_level, n);
            cursor.left = n;
            const stored = payload[levels_len..];
            const values_size = header.uncompressed_size - levels_len;
            const body: []const u8 = if (values_size == 0) &.{} else if (info.is_compressed) try decompress(ctx, stored, values_size, buffer, 0) else stored;
            if (body.len != values_size) return error.CorruptPage;
            try beginValues(ctx, cursor, body, info.encoding);
        },
        else => return error.UnsupportedPage,
    }
}

fn startWindow(ctx: Context, cursor: *Cursor, header: metadata.PageHeader) Error![]const u8 {
    const buffer = &ctx.scratch.decompressed;
    const source = ctx.stored.?;
    const allocator = ctx.scratch_allocator;
    try takeRoom(allocator, buffer, snappy.window_capacity);
    var window: snappy.Window = try .init(source, header.uncompressed_size, ctx.scratch.slides);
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

noinline fn reachValues(step: Step, present: usize) Error!void {
    const cursor = step.cursor;
    try keepLent(step);
    if (cursor.encoding == .plain) {
        const width = widthOf(step.ctx.column) orelse return;
        const stride = if (cursor.has_lengths) width + length_size else width;
        return moveWindow(step, cursor.pos, std.math.mul(usize, present, stride) catch return error.CorruptPage);
    }
    if (present == 0) return;
    const decoder = try indexDecoder(step);
    const passed = cursor.body.len - decoder.bytes.len;
    try moveWindow(step, passed + decoder.nextByte(), 9 * present + 64);
    const window = &cursor.window.?;
    decoder.goOn(cursor.body, window.size - window.end);
}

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
        const left = cursor.body[read.bytes..];
        ahead = if (left.len < 4) 4 else 4 + @as(usize, std.mem.readInt(u32, left[0..4], .little));
    }
}

fn storedArrays(step: Step, ends: []u32, bytes: *std.ArrayList(u8)) Error!void {
    switch (step.cursor.encoding) {
        .plain => try plainArrays(step, ends, bytes),
        .delta_length_byte_array => try deltaLengthArrays(step, bytes, ends),
        .delta_byte_array => try deltaArrays(step, bytes, ends),
        else => return error.UnsupportedEncoding,
    }
}

fn checkEncoding(physical: metadata.PhysicalType, encoding: metadata.Encoding) Error!void {
    const supported = switch (physical) {
        .boolean => encoding == .plain or encoding == .rle,
        .int32, .int64 => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary or encoding == .delta_binary_packed or encoding == .byte_stream_split,
        .float, .double => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary or encoding == .byte_stream_split or encoding == .alp,
        .int96 => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary,
        .byte_array => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary or encoding == .delta_length_byte_array or encoding == .delta_byte_array,
        .fixed_len_byte_array => encoding == .plain or encoding == .plain_dictionary or encoding == .rle_dictionary or encoding == .delta_length_byte_array or encoding == .delta_byte_array or encoding == .byte_stream_split,
        _ => return error.UnsupportedPhysicalType,
    };
    if (!supported) return error.UnsupportedEncoding;
}

fn decompress(ctx: Context, payload: []const u8, uncompressed_size: usize, buffer: *DecodeBuffer, spare: usize) Error![]const u8 {
    if (ctx.compression == .uncompressed) return if (payload.len == uncompressed_size) payload else error.CorruptPage;
    if (!codec.isSupported(ctx.compression)) return error.UnsupportedCompression;
    try takeRoom(ctx.scratch_allocator, buffer, uncompressed_size + spare);
    buffer.items.len = uncompressed_size;
    if (ctx.reading == .streamed) try snappy.decodeFrom(ctx.stored.?, buffer.items) else try codec.decompress(&ctx.shared.codec, ctx.compression, payload, buffer.items);
    return buffer.items;
}

fn takeRoom(allocator: std.mem.Allocator, buffer: anytype, count: usize) Error!void {
    buffer.clearRetainingCapacity();
    if (count <= buffer.capacity) return;
    if (memory.mayHoldHugePages(std.mem.sliceAsBytes(buffer.allocatedSlice()))) buffer.clearAndFree(allocator);
    try buffer.ensureTotalCapacityPrecise(allocator, count);
    memory.adviseHugePages(allocator, std.mem.sliceAsBytes(buffer.allocatedSlice()));
}

fn widthOf(column: Column) ?usize {
    return column.physical_type.fixedWidth(std.math.cast(usize, column.type_length) orelse 0);
}

fn levelsSection(body: []const u8, pos: *usize, encoding: metadata.Encoding, max_level: u16, n: usize) Error!Levels {
    const rest = body[pos.*..];
    switch (encoding) {
        .rle => {
            const section = try lengthPrefixed(rest);
            pos.* += 4 + section.len;
            return .ofRuns(section, max_level, n);
        },
        .bit_packed => {
            const width = encodings.bitWidth(max_level);
            const total_bits = std.math.mul(usize, n, width) catch return error.CorruptPage;
            const bytes = (total_bits + 7) / 8;
            if (bytes > rest.len) return error.CorruptPage;
            pos.* += bytes;
            return .{ .msb = try .init(rest, width) };
        },
        else => return error.UnsupportedEncoding,
    }
}

fn lengthPrefixed(bytes: []const u8) Error![]const u8 {
    if (bytes.len < 4) return error.CorruptPage;
    const len = std.mem.readInt(u32, bytes[0..4], .little);
    if (len > bytes.len - 4) return error.CorruptPage;
    return bytes[4..][0..len];
}

fn beginValues(ctx: Context, cursor: *Cursor, body: []const u8, encoding: metadata.Encoding) Error!void {
    const column = ctx.column;
    cursor.body = body;
    cursor.encoding = encoding;
    switch (encoding) {
        .rle => cursor.indices = try .init(try lengthPrefixed(body), 1),
        .delta_binary_packed => cursor.values = .{ .src = body },
        .delta_length_byte_array => {
            cursor.lengths = .{ .src = body };
            var lengths = cursor.lengths;
            cursor.data_pos = try lengths.skipAll(i32);
        },
        .delta_byte_array => {
            cursor.prefixes = .{ .src = body };
            var prefixes = cursor.prefixes;
            const prefix_end = try prefixes.skipAll(i32);
            cursor.lengths = .{ .src = body[prefix_end..] };
            var suffixes = cursor.lengths;
            cursor.data_pos = prefix_end + try suffixes.skipAll(i32);
        },
        .plain => {
            cursor.plain_bits = column.physical_type == .boolean;
            cursor.has_lengths = column.physical_type == .fixed_len_byte_array and try findLengths(ctx, cursor);
        },
        .alp => {
            cursor.alp = try .init(body);
            ctx.scratch.vector.clearRetainingCapacity();
        },
        .plain_dictionary, .rle_dictionary => if (body.len > 0 and body[0] > encodings.max_bit_width) return error.CorruptPage,
        .byte_stream_split => {
            cursor.present_total = try countPresent(ctx, cursor);
            const total_bytes = std.math.mul(usize, cursor.present_total, widthOf(column) orelse 0) catch return error.CorruptPage;
            if (total_bytes != body.len) return error.CorruptPage;
        },
        else => {},
    }
}

fn findLengths(ctx: Context, cursor: *const Cursor) Error!bool {
    const width = widthOf(ctx.column) orelse return false;
    if (cursor.body.len < length_size or !hasLength(cursor.body, width)) return false;
    const count = try countPresent(ctx, cursor);
    const window = cursor.window orelse return holdsLengths(cursor.body, count, width);
    return window.size - cursor.values_at == count * (width + length_size);
}

fn holdsLengths(body: []const u8, count: usize, width: usize) bool {
    const stride = width + length_size;
    return count > 0 and body.len == count * stride and hasLength(body, width) and hasLength(body[body.len - stride ..], width);
}

fn hasLength(entry: []const u8, width: usize) bool {
    return std.mem.readInt(u32, entry[0..length_size], .little) == width;
}

fn dropLengths(out: []u8, stored: []const u8, width: usize) Error!void {
    for (0..out.len / width) |i| {
        const entry = stored[i * (width + length_size) ..][0 .. width + length_size];
        if (!hasLength(entry, width)) return error.CorruptPage;
        @memmove(out[i * width ..][0..width], entry[length_size..]);
    }
}

fn countPresent(ctx: Context, cursor: *const Cursor) Error!usize {
    const level = ctx.column.max_definition_level;
    return if (level == 0) cursor.left else countLevels(ctx, cursor.def, cursor.left, level, level);
}

fn countLevels(ctx: Context, levels: Levels, n: usize, max_level: u16, value: u16) Error!usize {
    var ahead = levels;
    var total: usize = 0;
    var left = n;
    while (left > 0) {
        const m = @min(left, count_step);
        try ctx.shared.levels.resize(ctx.scratch_allocator, m);
        const out = ctx.shared.levels.items;
        try ahead.decode(out, max_level);
        for (out) |level| total += @intFromBool(level == value);
        left -= m;
    }
    return total;
}

fn record(batch: *ColumnChunk, n: usize, counts: Counts) Counts {
    batch.null_entries += n - counts.present;
    batch.null_slots += counts.slots - counts.present;
    return counts;
}

fn clearPastLastSlot(batch: *ColumnChunk) void {
    const bitmap = batch.validity_bits.items;
    std.debug.assert(bitmap.len == 0 or bitmap.len == (batch.value_count + 7) / 8);
    const used: u3 = @truncate(batch.value_count);
    if (bitmap.len > 0 and used > 0) bitmap[bitmap.len - 1] &= (@as(u8, 1) << used) - 1;
}

fn decodeEntries(step: Step, n: usize, previous: ?u16) Error!void {
    const ctx = step.ctx;
    const batch = step.batch;
    const cursor = step.cursor;
    if (n > cursor.left) return error.CorruptPage;
    if (n == 0) return;
    if (batch.physical_type == .byte_array and batch.offsets.items.len == 0) try batch.offsets.append(ctx.allocator, 0);
    if (batch.dictionary and batch.dict_offsets.items.len == 0) try batch.dict_offsets.append(ctx.allocator, 0);
    const max_rep = ctx.column.max_repetition_level;
    if (max_rep > 0) {
        const out = try addSlice(ctx.allocator, &batch.rep_levels, n);
        try cursor.rep.decode(out, max_rep);
        batch.row_count += bits.countZeroLevels(out);
    } else batch.row_count += n;
    const counts = try levelStep(step, n);
    if (max_rep > 0 and !reader_mod.levelsFormLists(ctx.column.list_definition_levels, batch.rep_levels.items[batch.len..], batch.def_levels.items[batch.len..], previous)) return error.CorruptPage;
    if (cursor.window != null) try reachValues(step, counts.present);
    if (!try lendValues(step, counts)) try valueStep(step, counts);
    cursor.left -= n;
    cursor.present_done += counts.present;
    batch.len += n;
    batch.value_count += counts.slots;
    clearPastLastSlot(batch);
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

fn indexDecoder(step: Step) Error!*encodings.RleDecoder {
    const cursor = step.cursor;
    if (cursor.indices == null) {
        const body = cursor.body;
        if (body.len == 0) return error.CorruptPage;
        cursor.indices = try encodings.RleDecoder.init(body[1..], body[0]);
    }
    return &cursor.indices.?;
}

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
    if (lengths > std.math.maxInt(i32) or total > rest.len or start + total > std.math.maxInt(u32)) return error.CorruptPage;
    @memcpy(try addSlice(step.ctx.allocator, bytes, total), rest[0..total]);
    cursor.data_pos += total;
}

fn deltaArrays(step: Step, bytes: *std.ArrayList(u8), ends: []u32) Error!void {
    if (ends.len == 0) return;
    const ctx = step.ctx;
    const cursor = step.cursor;
    const previous = &ctx.scratch.previous;
    try ctx.shared.indices.resize(ctx.scratch_allocator, ends.len);
    const prefixes = ctx.shared.indices.items;
    try cursor.prefixes.next(i32, signed(prefixes));
    try cursor.lengths.next(i32, signed(ends));
    const rest = cursor.body[cursor.data_pos..];
    const start = bytes.items.len;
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

fn levelStep(step: Step, n: usize) Error!Counts {
    const ctx = step.ctx;
    const batch = step.batch;
    const column = ctx.column;
    const max_def = column.max_definition_level;
    if (max_def == 0) return .{ .present = n, .slots = n };
    const keep = max_def > 1 or column.max_repetition_level > 0;
    const spaced = batch.layout == .spaced;
    if (!keep and step.cursor.def == .rle) {
        const decoder = &step.cursor.def.rle;
        if (spaced) {
            try growBitmap(ctx.allocator, &batch.validity_bits, batch.value_count + n);
            const present = try encodings.decodeBitsFrom(decoder, batch.validity_bits.items, batch.value_count, n);
            return record(batch, n, .{ .present = present, .slots = n });
        }
        try ctx.shared.bitmap.resize(ctx.scratch_allocator, n / 8 + 1);
        const present = try encodings.decodeBitsFrom(decoder, ctx.shared.bitmap.items, 0, n);
        return record(batch, n, .{ .present = present, .slots = present });
    }
    const out: []u16 = if (keep) try addSlice(ctx.allocator, &batch.def_levels, n) else blk: {
        try ctx.shared.levels.resize(ctx.scratch_allocator, n);
        break :blk ctx.shared.levels.items;
    };
    try step.cursor.def.decode(out, max_def);
    const present = bits.countAtLeast(out, max_def);
    if (!spaced) return record(batch, n, .{ .present = present, .slots = present });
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

noinline fn lendValues(step: Step, counts: Counts) Error!bool {
    const batch = step.batch;
    const cursor = step.cursor;
    try keepLent(step);
    if (!step.ctx.borrow_values or cursor.encoding != .plain or cursor.has_lengths or counts.slots != counts.present or batch.value_count != 0) return false;
    const width = widthOf(step.ctx.column) orelse return false;
    const len = std.math.mul(usize, counts.present, width) catch return error.CorruptPage;
    if (len > cursor.body.len - cursor.pos) return error.CorruptPage;
    batch.borrowed_values = cursor.body[cursor.pos..][0..len];
    cursor.pos += len;
    return true;
}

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
            try step.ctx.shared.indices.resize(step.ctx.scratch_allocator, present);
            const indices = step.ctx.shared.indices.items;
            try decoder.decode(u32, indices);
            for (indices, 0..) |value, i| bits.set(values_bits, slot_base + i, value & 1 == 1);
        },
        else => return error.UnsupportedEncoding,
    }
    if (validity) |range| expandBits(values_bits, slot_base, counts.slots, present, range);
}

fn dictionaryStep(step: Step, slot_base: usize, counts: Counts, validity: ?BitRange) Error!void {
    const ctx = step.ctx;
    const batch = step.batch;
    const cursor = step.cursor;
    const slots = counts.slots;
    const present = counts.present;
    const index_region = try addSlice(ctx.allocator, &batch.value_bytes, slots * @sizeOf(u32));
    const dense = @as([*]u32, @ptrCast(@alignCast(index_region.ptr)))[0..present];
    const first_entry = batch.dict_offsets.items.len - 1;
    if (first_entry + present > std.math.maxInt(u32)) return error.DictionaryTooLarge;
    switch (cursor.encoding) {
        .plain_dictionary, .rle_dictionary => if (present > 0) {
            if (ctx.scratch.dict_count == 0) return error.CorruptPage;
            const decoder = try indexDecoder(step);
            try decoder.decode(u32, dense);
            try mapChunkIndices(step, dense);
        },
        else => {
            try storedArrays(step, try addSlice(ctx.allocator, &batch.dict_offsets, present), &batch.bytes);
            for (dense, first_entry..) |*index, entry| index.* = @intCast(entry);
        },
    }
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
    switch (cursor.encoding) {
        .plain_dictionary, .rle_dictionary => if (present > 0) {
            if (ctx.scratch.dict_count == 0) return error.CorruptPage;
            const decoder = try indexDecoder(step);
            try ctx.scratch.dict_values.ensureUnusedCapacity(ctx.scratch_allocator, encodings.copy_window);
            try encodings.gatherByteArrays(ctx.allocator, ctx.scratch.dict_ends.items, ctx.scratch.dict_values.allocatedSlice(), decoder, ends[0..present], &batch.bytes);
        },
        else => try storedArrays(step, ends[0..present], &batch.bytes),
    }
    if (validity) |range| expandEnds(ends, present, previous_end, range);
}

fn fixedStep(step: Step, counts: Counts, validity: ?BitRange) Error!void {
    const ctx = step.ctx;
    const batch = step.batch;
    const cursor = step.cursor;
    const slots = counts.slots;
    const present = counts.present;
    const width = widthOf(ctx.column) orelse return error.UnsupportedPhysicalType;
    const region = try addSlice(ctx.allocator, &batch.value_bytes, slots * width);
    switch (cursor.encoding) {
        .plain => {
            const stride = if (cursor.has_lengths) width + length_size else width;
            const len = std.math.mul(usize, present, stride) catch return error.CorruptPage;
            if (len > cursor.body.len - cursor.pos) return error.CorruptPage;
            const stored = cursor.body[cursor.pos..][0..len];
            cursor.pos += len;
            if (!cursor.has_lengths) return scatterFixed(width, region, stored, validity);
            try dropLengths(region[0 .. present * width], stored, width);
            if (validity) |range| expandDense(region, width, present, slots, range);
        },
        .delta_binary_packed => {
            switch (batch.physical_type) {
                .int32 => if (present > 0) try cursor.values.next(i32, @as([*]i32, @ptrCast(@alignCast(region.ptr)))[0..present]),
                .int64 => if (present > 0) try cursor.values.next(i64, @as([*]i64, @ptrCast(@alignCast(region.ptr)))[0..present]),
                else => return error.UnsupportedEncoding,
            }
            if (validity) |valid| expandDense(region, width, present, slots, valid);
        },
        .alp => {
            if (present > 0) if (width == 4) try alpValues(f32, step, region[0 .. present * 4]) else try alpValues(f64, step, region[0 .. present * 8]);
            if (validity) |range| expandDense(region, width, present, slots, range);
        },
        .byte_stream_split => {
            switch (width) {
                inline 4, 8 => |known| splitStreams(known, region, cursor.body, cursor.present_total, cursor.present_done, present, validity),
                else => splitStreamsAny(width, region, cursor.body, cursor.present_total, cursor.present_done, present, validity),
            }
        },
        .plain_dictionary, .rle_dictionary => try gatherDictionary(step, region, width, present, validity),
        .delta_length_byte_array, .delta_byte_array => {
            if (batch.physical_type != .fixed_len_byte_array) return error.UnsupportedEncoding;
            const temp = &ctx.shared.temp_bytes;
            temp.clearRetainingCapacity();
            try ctx.shared.temp_ends.resize(ctx.scratch_allocator, present);
            try storedArrays(step, ctx.shared.temp_ends.items, temp);
            for (ctx.shared.temp_ends.items, 1..) |end, count| if (end != count * width) return error.CorruptPage;
            @memcpy(region[0..temp.items.len], temp.items);
            if (validity) |range| expandDense(region, width, present, slots, range);
        },
        else => return error.UnsupportedEncoding,
    }
}

fn alpValues(comptime F: type, step: Step, region: []u8) Error!void {
    const cursor = step.cursor;
    const decoder = &cursor.alp;
    const vector = &step.ctx.scratch.vector;
    const out = @as([*]F, @ptrCast(@alignCast(region.ptr)))[0 .. region.len / @sizeOf(F)];
    var filled: usize = 0;
    while (filled < out.len) {
        const held = std.mem.bytesAsSlice(F, vector.items)[cursor.vector_pos..];
        const count = @min(if (held.len > 0) held.len else decoder.nextCount(), out.len - filled);
        const values = out[filled..][0..count];
        if (count == 0) return error.CorruptPage;
        if (held.len > 0) {
            @memcpy(values, held[0..count]);
            cursor.vector_pos += count;
        } else if (count == decoder.nextCount()) {
            try decoder.next(F, values);
        } else {
            try takeRoom(step.ctx.scratch_allocator, vector, decoder.nextCount() * @sizeOf(F));
            vector.items.len = decoder.nextCount() * @sizeOf(F);
            cursor.vector_pos = 0;
            try decoder.next(F, @ptrCast(@alignCast(std.mem.bytesAsSlice(F, vector.items))));
            continue;
        }
        filled += count;
    }
}

fn addSlice(allocator: std.mem.Allocator, list: anytype, count: usize) Error![]std.meta.Elem(@TypeOf(list.items)) {
    const needed = list.items.len + count;
    if (needed > list.capacity) try list.ensureTotalCapacityPrecise(allocator, needed + needed / 8);
    return list.addManyAsSliceAssumeCapacity(count);
}

fn growBitmap(allocator: std.mem.Allocator, bitmap: anytype, len: usize) Error!void {
    const bytes = (len + 7) / 8;
    if (bytes > bitmap.items.len) _ = try addSlice(allocator, bitmap, bytes - bitmap.items.len);
}

fn gatherDictionary(step: Step, region: []u8, width: usize, present: usize, validity: ?BitRange) Error!void {
    const ctx = step.ctx;
    if (present == 0) return bits.fillBytes(region, 0);
    const count = ctx.scratch.dict_count;
    if (count == 0) return error.CorruptPage;
    const decoder = try indexDecoder(step);
    try ctx.scratch.dict_values.ensureUnusedCapacity(ctx.scratch_allocator, encodings.copy_window);
    const dict = ctx.scratch.dict_values.allocatedSlice();
    switch (width) {
        inline 4, 7, 8, 12 => |known| return if (validity) |range| gatherChunks(known, region, dict, count, decoder, present, range) else gatherDense(known, region, dict, count, decoder, present),
        else => {},
    }
    try ctx.shared.indices.resize(ctx.scratch_allocator, present);
    const indices = ctx.shared.indices.items;
    try decoder.decode(u32, indices);
    if (bits.largest(u32, indices) >= count) return error.CorruptPage;
    for (indices, 0..) |index, k| @memcpy(region[k * width ..][0..width], dict[index * width ..][0..width]);
    if (validity) |range| expandDense(region, width, present, region.len / width, range);
}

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

// --- Kernels ---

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

fn joinLanes(comptime width: usize, out: [][width]u8, body: []const u8, total: usize, at: usize) void {
    const block = 16;
    var i: usize = 0;
    if (width == 2 or width == 4 or width == 8) while (i + block <= out.len) : (i += block) {
        const Lane = @Vector(block, u8);
        var lanes: [width]Lane = undefined;
        inline for (&lanes, 0..) |*lane, b| lane.* = bits.loadAs(Lane, body[b * total + at + i ..][0..block]);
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

fn zipped(comptime first: i32) [16]i32 {
    var places: [16]i32 = undefined;
    for (0..8) |k| {
        places[2 * k] = first + k;
        places[2 * k + 1] = ~(first + @as(i32, k));
    }
    return places;
}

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

fn scatterFixed(width: usize, region: []u8, dense: []const u8, validity: ?BitRange) void {
    const range = validity orelse return @memcpy(region, dense);
    switch (width) {
        inline 4, 8, 12 => |known| scatterWidth(known, region, dense, range),
        else => {
            @memcpy(region[0..dense.len], dense);
            expandDense(region, width, dense.len / width, range.len, range);
        },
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

inline fn masked(comptime width: usize, entry: [width]u8, bit: u8) [width]u8 {
    if (width == 4 or width == 8) {
        const Word = @Int(.unsigned, width * 8);
        return @bitCast(@as(Word, @bitCast(entry)) & (@as(Word, 0) -% bit));
    }
    return @as(@Vector(width, u8), entry) & @as(@Vector(width, u8), @splat(@as(u8, 0) -% bit));
}

fn gatherChunks(comptime width: usize, region: []u8, dict: []const u8, dict_count: usize, decoder: *encodings.RleDecoder, present: usize, validity: BitRange) Error!void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    const entries: [*]const Slot = @ptrCast(dict.ptr);
    var buf: [index_block + 1]u32 = undefined;
    var pos: usize = 0;
    var have: usize = 0;
    buf[have] = 0;
    var undecoded = present;
    var i: usize = 0;
    while (i < out.len) {
        const take = @min(64, out.len - i);
        const full = lowMask(take);
        const mask = bits.load64(validity.bits, validity.start + i) & full;
        const n: usize = @popCount(mask);
        if (have - pos < n) {
            std.mem.copyForwards(u32, buf[0 .. have - pos], buf[pos..have]);
            have -= pos;
            pos = 0;
            const block = @min(index_block - have, undecoded);
            try decoder.decode(u32, buf[have..][0..block]);
            if (bits.largest(u32, buf[have..][0..block]) >= dict_count) return error.CorruptPage;
            have += block;
            buf[have] = 0;
            undecoded -= block;
            if (have < n) return error.CorruptPage;
        }
        const chunk = out[i..][0..take];
        if (mask == full) {
            gatherEntries(width, chunk, entries, buf[pos..][0..take]);
        } else if (mask == 0) {
            bits.fillBytes(std.mem.sliceAsBytes(chunk), 0);
        } else {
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

fn gatherEntries(comptime width: usize, out: [][width]u8, entries: [*]const [width]u8, indices: []const u32) void {
    const pairs = 4;
    var i: usize = 0;
    while (i + 2 * pairs <= out.len) : (i += 2 * pairs) {
        inline for (0..pairs) |p| {
            const two = std.mem.readInt(u64, std.mem.asBytes(indices[i + 2 * p ..][0..2]), .little);
            out[i + 2 * p] = entries[@as(u32, @truncate(two))];
            out[i + 2 * p + 1] = entries[@intCast(two >> 32)];
        }
    }
    while (i < out.len) : (i += 1) out[i] = entries[indices[i]];
}

fn gatherDense(comptime width: usize, region: []u8, dict: []const u8, dict_count: usize, decoder: *encodings.RleDecoder, present: usize) Error!void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0..present];
    const entries: [*]const Slot = @ptrCast(dict.ptr);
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
            if (bits.largest(u32, buf[0..take]) >= dict_count) return error.CorruptPage;
            const moves = if (word_moves) (if (i + take == present) take - 1 else take) else 0;
            for (buf[0..moves], i..) |index, slot| {
                const word = std.mem.readInt(u64, dict[@as(usize, index) * width ..][0..8], .little);
                std.mem.writeInt(u64, region[slot * width ..][0..8], word, .little);
            }
            gatherEntries(width, out[i + moves ..][0 .. take - moves], entries, buf[moves..take]);
            i += take;
        }
    }
}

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

pub const Limits = struct {
    max_stored_page_bytes: usize,
    max_header_bytes: usize,
    max_decode_bytes: usize,
    shared: *Shared,
};

pub const ReadError = reader_mod.ReadError;

const Chunk = struct {
    column: metadata.Column = .{ .node = 0, .path = &.{}, .physical_type = .boolean, .type_length = 0, .max_definition_level = 0, .max_repetition_level = 0, .element_definition_level = 0 },
    compression: metadata.Codec = .uncompressed,
    start: u64 = 0,
    declared: u64 = 0,
    end: u64 = 0,
    total: u64 = 0,
};

pub const PageReader = struct {
    reader: *const reader_mod.Reader,
    allocator: std.mem.Allocator,
    chunk: Chunk = .{},
    pos: u64 = 0,
    ahead_end: u64 = 0,
    remaining: u64 = 0,
    scratch: Scratch = .{},
    cursor: Cursor = .{},
    batch: reader_mod.ColumnChunk = .{},
    stored: std.ArrayList(u8) = .empty,
    stored_at: u64 = 0,
    stored_size: usize = 0,
    seen_dictionary: bool = false,
    seen_data: bool = false,
    held_dictionary: ?struct { start: u64, data: u64, count: usize } = null,
    tail_checked: bool = false,
    dictionary: bool = false,
    locations: []const metadata.PageLocation = &.{},
    next_page: usize = 0,
    stop_page: usize = 0,
    rows: u64 = 0,
    layout: reader_mod.Layout = .spaced,
    last_definition: ?u16 = null,
    borrow_values: bool = false,

    pub fn init(reader: *const reader_mod.Reader, row_group: usize, column_index: usize) ReadError!PageReader {
        var pages: PageReader = .{ .reader = reader, .allocator = reader.gpa };
        errdefer pages.deinit();
        try pages.open(row_group, column_index);
        return pages;
    }

    pub fn open(pages: *PageReader, row_group: usize, column_index: usize) ReadError!void {
        const reader = pages.reader;
        const span = try reader.chunkSpan(row_group, column_index);
        const chunk: Chunk = .{
            .column = reader.metadata.columns[column_index],
            .compression = span.chunk.codec,
            .start = span.start,
            .declared = span.declared,
            .end = span.end,
            .total = @intCast(span.chunk.num_values),
        };
        if (reader.metadata.row_groups[row_group].num_rows == 0) {
            var probe: PageReader = .{ .reader = reader, .allocator = reader.gpa, .chunk = chunk };
            defer probe.deinit();
            probe.rewind();
            try probe.checkNoValues();
        }
        pages.chunk = chunk;
        pages.rewind();
    }

    fn checkNoValues(pages: *PageReader) reader_mod.ReadError!void {
        if (pages.chunk.total != 0) return error.InvalidMetadata;
        var shared: Shared = .{};
        defer shared.deinit(pages.reader.gpa);
        const limits: Limits = .{ .max_stored_page_bytes = 0, .max_header_bytes = pages.reader.options.max_header_bytes, .max_decode_bytes = 0, .shared = &shared };
        while (pages.pos < pages.chunk.declared) {
            const header = pages.readHeader(limits) catch |err| return switch (err) {
                error.HeaderTooLarge => error.CorruptPage,
                else => |other| other,
            };
            if (header.compressed_size > pages.chunk.end - pages.pos) return error.Truncated;
            if (header.valueCount() != 0) return error.InvalidMetadata;
            pages.pos += header.compressed_size;
        }
    }

    pub fn deinit(pages: *PageReader) void {
        const allocator = pages.reader.gpa;
        pages.scratch.deinit(allocator);
        pages.batch.deinit(pages.allocator);
        pages.stored.deinit(allocator);
        pages.* = undefined;
    }

    pub fn heldBytes(pages: *const PageReader) usize {
        const scratch = &pages.scratch;
        return batchBytes(&pages.batch) + capacityOf(.{ scratch.decompressed, scratch.level_bytes, scratch.dict_values, scratch.dict_ends, scratch.dict_map, scratch.previous });
    }

    pub fn rewind(pages: *PageReader) void {
        pages.pos = pages.chunk.start;
        pages.ahead_end = pages.chunk.end;
        pages.remaining = pages.chunk.total;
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

    pub fn seek(pages: *PageReader, limits: Limits, locations: []const metadata.PageLocation, rows: u64, row: u64, end: u64) ReadError!u64 {
        if (locations.len == 0 or row >= end or end > rows) return error.InvalidMetadata;
        pages.rewind();
        const first_offset: u64 = @intCast(locations[0].offset);
        const held = pages.held_dictionary;
        if (held != null and held.?.start == pages.chunk.start and held.?.data == first_offset) {
            pages.scratch.dict_count = held.?.count;
            pages.seen_dictionary = true;
        } else if (pages.chunk.start < first_offset) {
            setColumn(&pages.batch, pages.chunk.column, pages.layout);
            pages.batch.dictionary = pages.dictionary;
            pages.pos = pages.chunk.start;
            pages.ahead_end = @min(pages.chunk.end, first_offset);
            while (pages.pos < first_offset) {
                try pages.readPage(limits);
                if (pages.seen_data) return error.CorruptPage;
            }
            if (pages.pos != first_offset) return error.CorruptPage;
            if (pages.seen_dictionary and !pages.dictionary) pages.held_dictionary = .{ .start = pages.chunk.start, .data = first_offset, .count = pages.scratch.dict_count };
        }
        pages.locations = locations;
        pages.rows = rows;
        const first = countBelow(locations, row + 1) - 1;
        const stop = countBelow(locations, end);
        const first_row: u64 = @intCast(locations[first].first_row);
        pages.next_page = first;
        pages.stop_page = stop;
        if (pages.chunk.column.max_repetition_level == 0) pages.remaining = pages.chunk.total - first_row;
        return row - first_row;
    }

    pub fn reaches(pages: *const PageReader, row: u64) bool {
        if (pages.locations.len == 0 or pages.next_page == pages.locations.len) return true;
        return row < @as(u64, @intCast(pages.locations[pages.next_page].first_row));
    }

    pub fn skipTo(pages: *PageReader, row: u64) u64 {
        pages.next_page = countBelow(pages.locations, row + 1) - 1;
        const first_row: u64 = @intCast(pages.locations[pages.next_page].first_row);
        pages.cursor = .{};
        pages.last_definition = null;
        if (pages.chunk.column.max_repetition_level == 0) pages.remaining = pages.chunk.total - first_row;
        return first_row;
    }

    pub fn extend(pages: *PageReader, end: u64) void {
        if (pages.locations.len > 0) pages.stop_page = countBelow(pages.locations, end);
    }

    fn countBelow(locations: []const metadata.PageLocation, limit: u64) usize {
        var lo: usize = 0;
        var hi: usize = locations.len;
        while (lo < hi) {
            const middle = lo + (hi - lo) / 2;
            if (@as(u64, @intCast(locations[middle].first_row)) < limit) lo = middle + 1 else hi = middle;
        }
        return lo;
    }

    fn pagesLeft(pages: *const PageReader) bool {
        if (pages.locations.len > 0) return pages.next_page < pages.stop_page;
        return pages.remaining > 0;
    }

    pub fn pending(pages: *const PageReader) u64 {
        return pages.cursor.left + if (pages.pagesLeft()) @max(pages.remaining, 1) else 0;
    }

    pub fn readWindow(pages: *PageReader, limits: Limits, max_entries: usize) ReadError!void {
        pages.batch.clear();
        _ = try pages.fill(limits, max_entries);
    }

    pub fn fill(pages: *PageReader, limits: Limits, max_entries: usize) ReadError!usize {
        setColumn(&pages.batch, pages.chunk.column, pages.layout);
        pages.batch.dictionary = pages.dictionary;
        while (pages.cursor.left == 0) {
            if (!pages.pagesLeft()) return 0;
            if (pages.locations.len > 0) {
                const location = pages.locations[pages.next_page];
                pages.pos = @intCast(location.offset);
                pages.ahead_end = @min(pages.chunk.end, pages.pos +| (std.math.cast(u64, location.compressed_size) orelse 0));
                pages.next_page += 1;
            }
            try pages.readPage(limits);
        }
        var call: Call = undefined;
        try call.begin(pages, limits);
        return pages.decodeNext(call.ctx, max_entries) catch |err| return call.explain(err);
    }

    fn decodeNext(pages: *PageReader, ctx: Context, max_entries: usize) Error!usize {
        const most: usize = if (pages.cursor.window != null) window_step else std.math.maxInt(usize);
        const n = @min(max_entries, pages.cursor.left, most);
        const step: Step = .{ .ctx = ctx, .batch = &pages.batch, .cursor = &pages.cursor };
        try decodeEntries(step, n, pages.last_definition);
        if (pages.chunk.column.max_repetition_level != 0) pages.last_definition = pages.batch.def_levels.getLastOrNull() orelse pages.last_definition;
        if (pages.cursor.left == 0) try finishDataPage(step);
        return n;
    }

    fn readHeader(pages: *PageReader, limits: Limits) ReadError!metadata.PageHeader {
        const bytes = &limits.shared.header;
        const limit: usize = @intCast(@min(pages.chunk.end - pages.pos, limits.max_header_bytes));
        var size: usize = @min(limit, 128);
        const parsed = while (true) {
            try bytes.ensureTotalCapacityPrecise(pages.reader.gpa, size);
            bytes.items.len = size;
            try pages.readAhead(limits, bytes.items, pages.pos);
            const result = metadata.parsePageHeader(bytes.items) catch |err| {
                if (err != error.InvalidThrift or size == limit) return if (size == limits.max_header_bytes) error.HeaderTooLarge else err;
                size = @min(limit, size *| 2);
                continue;
            };
            break result;
        };
        pages.pos += parsed.len;
        return parsed.header;
    }

    fn checkTail(pages: *PageReader, limits: Limits) ReadError!void {
        if (pages.tail_checked or pages.locations.len > 0) return;
        pages.tail_checked = true;
        while (pages.pos < pages.chunk.declared) {
            const header = try pages.readHeader(limits);
            if (header.compressed_size > pages.chunk.end - pages.pos) return error.Truncated;
            try checkTrailingPage(header);
            pages.pos += header.compressed_size;
        }
    }

    fn readPage(pages: *PageReader, limits: Limits) ReadError!void {
        if (pages.pos == pages.chunk.end or pages.pos >= pages.chunk.declared) return error.Truncated;
        const header = try pages.readHeader(limits);
        if (header.compressed_size > limits.max_stored_page_bytes or header.uncompressed_size > pages.reader.options.max_uncompressed_page_bytes) return error.PageTooLarge;
        if (header.compressed_size > pages.chunk.end - pages.pos) return error.Truncated;
        const count = header.valueCount();
        if (count > pages.remaining) return error.CorruptPage;
        pages.stored_at = pages.pos;
        pages.stored_size = header.compressed_size;
        pages.pos += header.compressed_size;
        switch (header.page_type) {
            .dictionary_page => {
                if (pages.seen_dictionary or pages.seen_data) return error.CorruptPage;
                pages.seen_dictionary = true;
                pages.held_dictionary = null;
            },
            .data_page, .data_page_v2 => pages.seen_data = true,
            .index_page => return,
            _ => return error.UnsupportedPage,
        }
        const reading = pages.readingOf(header);
        const payload: ?[]const u8 = if (reading == .held) try pages.readPayload(limits, header) else null;
        var call: Call = undefined;
        try call.begin(pages, limits);
        call.ctx.reading = reading;
        try call.stored.checkSum(header, payload);
        pages.startPage(call.ctx, header, payload orelse &.{}) catch |err| return call.explain(err);
        if (count > 0 and pages.remaining == 0) try pages.checkTail(limits);
    }

    fn readingOf(pages: *const PageReader, header: metadata.PageHeader) Reading {
        if (pages.chunk.compression != .snappy) return .held;
        if (!pages.dictionary and readsWindow(pages.chunk.column, header)) return .windowed;
        const levels_lie_apart = header.page_type == .data_page_v2;
        return if (pages.reader.source == .file and header.compressed_size > piece_bytes and !levels_lie_apart) .streamed else .held;
    }

    fn readPayload(pages: *PageReader, limits: Limits, header: metadata.PageHeader) ReadError![]const u8 {
        switch (pages.reader.source) {
            .buffer => |bytes| return bytes[@intCast(pages.stored_at)..][0..pages.stored_size],
            .file => {
                const buffer = pages.payloadBuffer(header, limits);
                try buffer.ensureTotalCapacityPrecise(pages.reader.gpa, pages.stored_size);
                buffer.items.len = pages.stored_size;
                try pages.readAhead(limits, buffer.items, pages.stored_at);
                return buffer.items;
            },
        }
    }

    fn startPage(pages: *PageReader, ctx: Context, header: metadata.PageHeader, payload: []const u8) Error!void {
        if (header.page_type == .dictionary_page) return decodeDictionary(ctx, header, payload, pages.dictionary);
        try startDataPage(ctx, &pages.cursor, header, payload);
        const entries = pages.cursor.left;
        if (try pages.indexedRows()) |rows| {
            const repeats = pages.chunk.column.max_repetition_level;
            const records = if (repeats == 0) entries else try countLevels(ctx, pages.cursor.rep, entries, repeats, 0);
            if (records != rows) return error.CorruptPage;
        }
        pages.remaining -= entries;
        if (entries == 0) try finishDataPage(.{ .ctx = ctx, .batch = &pages.batch, .cursor = &pages.cursor });
    }

    fn indexedRows(pages: *const PageReader) error{CorruptPage}!?u64 {
        if (pages.locations.len == 0) return null;
        const first_row: u64 = @intCast(pages.locations[pages.next_page - 1].first_row);
        const next_row: u64 = if (pages.next_page < pages.locations.len) @intCast(pages.locations[pages.next_page].first_row) else pages.rows;
        return std.math.sub(u64, next_row, first_row) catch error.CorruptPage;
    }

    fn payloadBuffer(pages: *PageReader, header: metadata.PageHeader, limits: Limits) *std.ArrayList(u8) {
        const transient = header.page_type == .dictionary_page or (header.page_type == .data_page and pages.chunk.compression != .uncompressed);
        return if (transient) &limits.shared.stored else &pages.stored;
    }

    fn readAhead(pages: *PageReader, limits: Limits, destination: []u8, offset: u64) reader_mod.ReadError!void {
        if (pages.reader.source != .file) return pages.readAt(destination, offset);
        const ahead = &limits.shared.ahead;
        const held = ahead.at(offset);
        const taken = @min(held.len, destination.len);
        @memcpy(destination[0..taken], held[0..taken]);
        const rest = destination[taken..];
        if (rest.len == 0) return;
        const from = offset + taken;
        const reach: usize = @intCast(@min(ReadAhead.size, pages.ahead_end -| from));
        if (reach <= rest.len) return pages.readAt(rest, from);
        try ahead.bytes.ensureTotalCapacityPrecise(pages.reader.gpa, ReadAhead.size);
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

const piece_bytes = 256 * 1024;

const StoredPage = struct {
    pages: *PageReader,
    buffer: *std.ArrayList(u8),
    failure: ?ReadError = null,

    fn source(stored: *StoredPage) snappy.Source {
        return .{ .size = stored.pages.stored_size, .context = stored, .read = read };
    }

    fn read(context: *anyopaque, offset: usize, size: usize) ?[]const u8 {
        const stored: *StoredPage = @ptrCast(@alignCast(context));
        return stored.piece(offset, size) catch |err| {
            stored.failure = err;
            return null;
        };
    }

    fn piece(stored: *StoredPage, offset: usize, size: usize) ReadError![]const u8 {
        const pages = stored.pages;
        const at = pages.stored_at + offset;
        if (pages.reader.source == .buffer) return pages.reader.source.buffer[@intCast(at)..][0..size];
        const taken = @min(size, piece_bytes);
        try stored.buffer.ensureTotalCapacityPrecise(pages.reader.gpa, taken);
        const bytes = stored.buffer.allocatedSlice()[0..taken];
        try pages.readAt(bytes, at);
        return bytes;
    }

    fn checkSum(stored: *StoredPage, header: metadata.PageHeader, payload: ?[]const u8) ReadError!void {
        const expected = header.crc orelse return;
        if (!stored.pages.reader.options.verify_checksums) return;
        var sum = codec.crc32(payload orelse &.{});
        var at: usize = if (payload) |bytes| bytes.len else 0;
        while (at < header.compressed_size) {
            const bytes = try stored.piece(at, header.compressed_size - at);
            sum = codec.updateCrc32(sum, bytes);
            at += bytes.len;
        }
        if (sum != expected) return error.PageChecksumMismatch;
    }
};

const Call = struct {
    budget: memory.Budget,
    output: memory.BudgetAllocator,
    work: memory.BudgetAllocator,
    stored: StoredPage,
    ctx: Context,

    fn begin(call: *Call, pages: *PageReader, limits: Limits) error{DecodeTooLarge}!void {
        const used = pages.heldBytes() + limits.shared.heldBytes();
        const limit = @min(pages.reader.options.max_decode_bytes orelse reader_mod.default_column_decode_bytes, limits.max_decode_bytes);
        if (used > limit) return error.DecodeTooLarge;
        call.budget = .{ .used = used, .limit = limit };
        call.output = .{ .backing = pages.allocator, .budget = &call.budget };
        call.work = .{ .backing = pages.reader.gpa, .budget = &call.budget };
        call.stored = .{ .pages = pages, .buffer = &limits.shared.stored };
        call.ctx = .{
            .allocator = call.output.allocator(),
            .scratch_allocator = call.work.allocator(),
            .scratch = &pages.scratch,
            .shared = limits.shared,
            .column = pages.chunk.column,
            .compression = pages.chunk.compression,
            .borrow_values = pages.borrow_values,
            .stored = call.stored.source(),
        };
    }

    fn explain(call: *const Call, err: Error) ReadError {
        if (call.stored.failure) |failure| return failure;
        return if (err == error.OutOfMemory and call.budget.denied) error.DecodeTooLarge else err;
    }
};

pub fn readWhole(
    reader: *reader_mod.Reader,
    allocator: std.mem.Allocator,
    row_group: usize,
    column_index: usize,
    layout: reader_mod.Layout,
    batch: *reader_mod.ColumnChunk,
) ReadError!void {
    var pages: PageReader = .{ .reader = reader, .allocator = allocator, .layout = layout, .scratch = reader.scratch, .batch = batch.* };
    defer {
        reader.scratch = pages.scratch;
        batch.* = pages.batch;
        pages.stored.deinit(reader.gpa);
    }
    try pages.open(row_group, column_index);
    reader.shared.ahead.bytes.clearRetainingCapacity();
    if (pages.chunk.total > std.math.maxInt(u32)) return error.ChunkTooLarge;
    switch (pages.chunk.column.physical_type) {
        .boolean, .int32, .int64, .int96, .float, .double, .byte_array, .fixed_len_byte_array => {},
        _ => return error.UnsupportedPhysicalType,
    }
    const limits: Limits = .{
        .max_stored_page_bytes = reader.options.max_uncompressed_page_bytes,
        .max_header_bytes = reader.options.max_header_bytes,
        .max_decode_bytes = std.math.maxInt(usize),
        .shared = &reader.shared,
    };
    setColumn(&pages.batch, pages.chunk.column, layout);
    var call: Call = undefined;
    try call.begin(&pages, limits);
    reserveChunk(call.ctx, &pages.batch, @intCast(pages.chunk.total)) catch |err| return call.explain(err);
    while (try pages.fill(limits, std.math.maxInt(usize)) != 0) {}
}

// --- Tests ---

const gpa = std.testing.allocator;

const TestPages = struct {
    scratch: Scratch = .{},
    shared: Shared = .{},
    batch: ColumnChunk = .{},
    cursor: Cursor = .{},
    column: Column,
    compression: metadata.Codec = .uncompressed,
    borrow_values: bool = false,

    fn of(physical: metadata.PhysicalType, nullable: bool, dictionary: bool) TestPages {
        const column: Column = .{ .node = 0, .path = &.{"x"}, .physical_type = physical, .type_length = 0, .max_definition_level = @intFromBool(nullable), .max_repetition_level = 0, .element_definition_level = 0 };
        var pages: TestPages = .{ .column = column, .batch = .{ .dictionary = dictionary } };
        setColumn(&pages.batch, column, .spaced);
        return pages;
    }

    fn deinit(pages: *TestPages, allocator: std.mem.Allocator) void {
        pages.scratch.deinit(allocator);
        pages.shared.deinit(allocator);
        pages.batch.deinit(allocator);
    }

    fn context(pages: *TestPages, allocator: std.mem.Allocator) Context {
        return .{ .allocator = allocator, .scratch_allocator = allocator, .scratch = &pages.scratch, .shared = &pages.shared, .column = pages.column, .compression = pages.compression, .borrow_values = pages.borrow_values };
    }

    fn readDictionary(pages: *TestPages, allocator: std.mem.Allocator, header: metadata.PageHeader, body: []const u8) Error!void {
        return decodeDictionary(pages.context(allocator), header, body, pages.batch.dictionary);
    }

    fn start(pages: *TestPages, allocator: std.mem.Allocator, header: metadata.PageHeader, body: []const u8) Error!void {
        return startDataPage(pages.context(allocator), &pages.cursor, header, body);
    }

    fn take(pages: *TestPages, allocator: std.mem.Allocator, entries: usize) Error!void {
        return decodeEntries(.{ .ctx = pages.context(allocator), .batch = &pages.batch, .cursor = &pages.cursor }, entries, null);
    }

    fn read(pages: *TestPages, allocator: std.mem.Allocator, header: metadata.PageHeader, body: []const u8, step: usize) Error!void {
        try pages.start(allocator, header, body);
        while (pages.cursor.left > 0) try pages.take(allocator, @min(step, pages.cursor.left));
        try checkEnd(&pages.cursor);
    }
};

fn dataHeader(values: u32, encoding: metadata.Encoding, size: usize) metadata.PageHeader {
    return .{ .page_type = .data_page, .uncompressed_size = @intCast(size), .compressed_size = @intCast(size), .data = .{ .num_values = values, .encoding = encoding, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
}

fn dictionaryHeader(values: u32, encoding: metadata.Encoding, size: usize) metadata.PageHeader {
    return .{ .page_type = .dictionary_page, .uncompressed_size = @intCast(size), .compressed_size = @intCast(size), .dictionary = .{ .num_values = values, .encoding = encoding } };
}

fn levelRun(comptime level: u8, comptime entries: u8) [2]u8 {
    return .{ entries << 1, level };
}

fn sizedLevels(comptime runs: []const u8) [4 + runs.len]u8 {
    return .{ runs.len, 0, 0, 0 } ++ runs[0..runs.len].*;
}

test "[failure] - [dictionary page]: rejects impossible entry counts before allocating offsets" {
    var pages: TestPages = .of(.byte_array, false, false);
    defer pages.deinit(gpa);
    try std.testing.expectError(error.CorruptPage, pages.readDictionary(std.testing.failing_allocator, dictionaryHeader(3, .plain, 0), &.{}));
}

test "[failure] - [dictionary page]: nothing but eight zero bytes may follow fixed-width entries" {
    const entries = [_]u8{ 1, 0, 0, 0, 2, 0, 0, 0 };
    for ([_]metadata.PhysicalType{ .int32, .fixed_len_byte_array }) |physical| {
        var pages = fixedPages(false, 4);
        defer pages.deinit(gpa);
        pages.column.physical_type = physical;
        for ([_][]const u8{ "", &fastparquet_padding, &.{0}, &.{ 0, 0, 0, 0, 0, 0, 0, 1 }, &@as([9]u8, @splat(0)) }, 0..) |rest, i| {
            const body = try std.mem.concat(gpa, u8, &.{ &entries, rest });
            defer gpa.free(body);
            const result = pages.readDictionary(gpa, dictionaryHeader(2, .plain, body.len), body);
            if (i > 1) try std.testing.expectError(error.CorruptPage, result) else {
                try result;
                try std.testing.expectEqualSlices(u8, &entries, pages.scratch.dict_values.items);
            }
        }
    }
}

test "[edge] - [dictionary page]: bytes past the counted texts are ignored, as PyArrow leaves them for a repeated text" {
    var pages: TestPages = .of(.byte_array, false, false);
    defer pages.deinit(gpa);
    const body = [_]u8{ 1, 0, 0, 0, 'a', 1, 0, 0, 0, 'b', 0, 0, 0, 0, 0 };
    try pages.readDictionary(gpa, dictionaryHeader(2, .plain, body.len), &body);
    try std.testing.expectEqualSlices(u8, "ab", pages.scratch.dict_values.items);
    try std.testing.expectEqualSlices(u32, &.{ 1, 2 }, pages.scratch.dict_ends.items);
}

test "[unit] - [alp]: any steps give the values of a page, with nulls and without" {
    const page = [_]u8{ 0, 0, 3, 20, 0, 0, 0 } ++ [_]u8{ 12, 0, 0, 0, 25, 0, 0, 0, 38, 0, 0, 0 } ++
        [_]u8{ 1, 0, 0, 0, 0, 0, 0, 0, 4, 0x10, 0x32, 0x54, 0x76 } ++ [_]u8{ 1, 0, 0, 0, 8, 0, 0, 0, 4, 0x10, 0x32, 0x54, 0x76 } ++ [_]u8{ 1, 0, 0, 0, 16, 0, 0, 0, 4, 0x10, 0x32 };
    const levels = sizedLevels(&levelRun(1, 5) ++ levelRun(0, 3) ++ levelRun(1, 15));
    var expected: [23]f32 = @splat(0);
    for (0..20) |i| expected[if (i < 5) i else i + 3] = @as(f32, @floatFromInt(i)) * 0.1;
    for ([_]bool{ false, true }) |nullable| for (1..24) |step| {
        var pages: TestPages = .of(.float, nullable, false);
        defer pages.deinit(gpa);
        const body: []const u8 = if (nullable) &(levels ++ page) else &page;
        const count: usize = if (nullable) 23 else 20;
        try pages.read(gpa, dataHeader(@intCast(count), .alp, body.len), body, step);
        const values = try pages.batch.values(f32);
        for (values, 0..) |value, i| try std.testing.expectEqual(if (nullable) expected[i] else expected[if (i < 5) i else i + 3], value);
        try std.testing.expect(pages.scratch.vector.capacity <= 32);
        for ([_]usize{ count - 1, count + 1 }) |other| {
            pages.batch.clear();
            const other_levels = sizedLevels(&levelRun(1, 21));
            const whole: []const u8 = if (nullable) &(other_levels ++ page) else &page;
            try std.testing.expectError(error.CorruptPage, pages.read(gpa, dataHeader(if (nullable) 21 else @intCast(other), .alp, whole.len), whole, step));
        }
    };
}

test "[edge] - [alp]: a page without a value has only its header, or nothing" {
    const levels = sizedLevels(&levelRun(0, 3));
    for ([_][]const u8{ "", &.{ 0, 0, 10, 0, 0, 0, 0 } }) |page| {
        const body = try std.mem.concat(gpa, u8, &.{ &levels, page });
        defer gpa.free(body);
        var pages: TestPages = .of(.double, true, false);
        defer pages.deinit(gpa);
        setColumn(&pages.batch, pages.column, .dense);
        try pages.read(gpa, dataHeader(3, .alp, body.len), body, 1);
        try std.testing.expectEqual(@as(usize, 3), pages.batch.null_entries);
    }
}

test "[failure] - [encodings]: refuses ALP pages of other types and Boolean dictionaries by name" {
    var pages: TestPages = .of(.boolean, false, false);
    defer pages.deinit(gpa);
    for ([_]metadata.Encoding{ .alp, .rle_dictionary }) |encoding| {
        try std.testing.expectError(error.UnsupportedEncoding, pages.start(gpa, dataHeader(1, encoding, 1), &.{0}));
    }
    for ([_]metadata.Encoding{ .plain, .plain_dictionary }) |encoding| {
        try std.testing.expectError(error.UnsupportedEncoding, pages.readDictionary(gpa, dictionaryHeader(8, encoding, 1), &.{0}));
    }
}

test "[failure] - [compression]: rejects unavailable codecs before allocating page output" {
    var pages: TestPages = .of(.int32, false, false);
    defer pages.deinit(gpa);
    pages.compression = .lzo;
    try std.testing.expectError(error.UnsupportedCompression, pages.start(std.testing.failing_allocator, dataHeader(1, .plain, 4), &.{}));
}

test "[unit] - [decode]: window growth keeps an eighth of slack" {
    var list: std.array_list.Aligned(u8, .@"16") = .empty;
    defer list.deinit(gpa);
    _ = try addSlice(gpa, &list, 625);
    try std.testing.expectEqual(@as(usize, 625 + 625 / 8), list.capacity);
    const before = list.items.ptr;
    _ = try addSlice(gpa, &list, 78);
    try std.testing.expectEqual(before, list.items.ptr);
    try std.testing.expectEqual(@as(usize, 703), list.items.len);
}

test "[property] - [Boolean expansion]: preserves nullable values, tails, and surrounding bits" {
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
    var batch: ColumnChunk = .{};
    defer batch.deinit(gpa);
    try batch.validity_bits.ensureTotalCapacity(gpa, 4);
    const stale = batch.validity_bits.unusedCapacitySlice();
    @memset(stale, 0xff);
    try growBitmap(gpa, &batch.validity_bits, 10);
    for (0..10) |i| bits.set(batch.validity_bits.items, i, i % 3 == 0);
    batch.value_count = 10;
    clearPastLastSlot(&batch);
    try std.testing.expectEqualSlices(u8, &.{ 0b0100_1001, 0b10 }, batch.validity_bits.items);
}

test "[property] - [dictionary gather]: every width gives each slot its entry, or zeros for a null" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for (0..160) |round| {
        const width = ([_]usize{ 4, 7, 8, 12, 5, 16, 1, 20 })[round % 8];
        var pages: TestPages = .of(.fixed_len_byte_array, true, false);
        defer pages.deinit(gpa);
        const offset = random.uintAtMost(usize, 9);
        const slots = random.uintAtMost(usize, 3000);
        const null_percent = if (round % 5 == 0) 0 else random.uintAtMost(u8, 100);
        const validity = try gpa.alloc(u8, (offset + slots) / 8 + 9);
        defer gpa.free(validity);
        random.bytes(validity);
        var present: usize = 0;
        for (offset..offset + slots) |at| {
            const valid = random.uintLessThan(u8, 100) >= null_percent;
            bits.set(validity, at, valid);
            present += @intFromBool(valid);
        }
        const index_width: u8 = random.intRangeAtMost(u8, 1, encodings.max_bit_width);
        const entries: u32 = random.intRangeAtMost(u32, 1, @intCast(@min(2048, @as(usize, 1) << @intCast(index_width))));
        random.bytes(try pages.scratch.dict_values.addManyAsSlice(gpa, entries * width));
        pages.scratch.dict_count = entries;
        const indices = try gpa.alloc(u32, present);
        defer gpa.free(indices);
        const longest_run = if (random.boolean()) @as(usize, 40) else 1;
        var i: usize = 0;
        while (i < present) {
            const run = @min(present - i, random.intRangeAtMost(usize, 1, longest_run));
            @memset(indices[i..][0..run], random.uintLessThan(u32, entries));
            i += run;
        }
        var body: std.Io.Writer.Allocating = .init(gpa);
        defer body.deinit();
        try body.writer.writeByte(index_width);
        try encodings.encodeHybrid(u32, &body.writer, indices, index_width);

        const expected = try gpa.alloc(u8, slots * width);
        defer gpa.free(expected);
        var k: usize = 0;
        for (0..slots) |at| {
            const slot = expected[at * width ..][0..width];
            if (bits.get(validity, offset + at)) {
                @memcpy(slot, pages.scratch.dict_values.items[indices[k] * width ..][0..width]);
                k += 1;
            } else @memset(slot, 0);
        }
        const region = try gpa.alloc(u8, slots * width);
        defer gpa.free(region);
        pages.cursor.body = body.written();
        const range: ?BitRange = if (slots == present) null else .{ .bits = validity, .start = offset, .len = slots };
        try gatherDictionary(.{ .ctx = pages.context(gpa), .batch = &pages.batch, .cursor = &pages.cursor }, region, width, present, range);
        try std.testing.expectEqualSlices(u8, expected, region);
    }
}

test "[property] - [BYTE_STREAM_SPLIT]: lane expansion matches the per-slot reference" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for (0..300) |_| {
        const slots = random.uintAtMost(usize, 700);
        const nullable = random.boolean();
        const validity = try gpa.alloc(u8, slots / 8 + 9);
        defer gpa.free(validity);
        random.bytes(validity);
        const present = if (nullable) bits.count(validity, 0, slots) else slots;
        const total = present + random.uintAtMost(usize, 300);
        const base = random.uintAtMost(usize, total - present);
        const range: ?BitRange = if (nullable) .{ .bits = validity, .start = 0, .len = slots } else null;
        inline for (.{ 4, 8 }) |width| {
            const body = try gpa.alloc(u8, width * total);
            defer gpa.free(body);
            random.bytes(body);
            const expected = try gpa.alloc(u8, slots * width);
            defer gpa.free(expected);
            const region = try gpa.alloc(u8, slots * width);
            defer gpa.free(region);
            splitStreamsAny(width, expected, body, total, base, present, range);
            splitStreams(width, region, body, total, base, present, range);
            try std.testing.expectEqualSlices(u8, expected, region);
        }
    }
}

test "[failure] - [decode]: an index equal to the dictionary's size is corrupt in a run and in a packed group" {
    const dict = [_]i32{ 10, 20, 30 };
    var out: [8]i32 = undefined;
    const run_of_last = [_]u8{ 16, 2 };
    const run_past_the_end = [_]u8{ 16, 3 };
    const group_to_last = [_]u8{ 3, 0b10_01_00_10, 0b00_10_01_00 };
    const group_past_the_end = [_]u8{ 3, 0b10_01_00_10, 0b11_10_01_00 };
    for ([_][]const u8{ &run_of_last, &group_to_last, &run_past_the_end, &group_past_the_end }, 0..) |indices, i| {
        var decoder = try encodings.RleDecoder.init(indices, 2);
        const result = gatherDense(4, std.mem.sliceAsBytes(&out), std.mem.sliceAsBytes(&dict), dict.len, &decoder, out.len);
        if (i < 2) try result else try std.testing.expectError(error.CorruptPage, result);
    }
}

test "[unit] - [decode]: any number of entries is gathered by their indices" {
    inline for (.{ 4, 7, 8, 12 }) |width| {
        var entries: [9][width]u8 = undefined;
        for (&entries, 1..) |*entry, i| entry.* = @splat(@intCast(i));
        var indices: [20]u32 = undefined;
        for (&indices, 0..) |*index, i| index.* = @intCast(i * 7 % entries.len);
        for (0..indices.len + 1) |count| {
            var out: [indices.len][width]u8 = @splat(@splat(0));
            gatherEntries(width, out[0..count], &entries, indices[0..count]);
            for (out, indices, 0..) |slot, index, i| try std.testing.expectEqual(if (i < count) entries[index] else @as([width]u8, @splat(0)), slot);
        }
    }
}

test "[edge] - [decode]: entries of seven bytes move as words only where a byte follows the last" {
    const entries = [_]u8{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21 };
    const padded = entries ++ [_]u8{0};
    const values = [_]u8{ 2, 0, 1, 1, 0, 2, 2, 1 };
    const packed_group = [_]u8{0x03} ++ values;
    for ([_][]const u8{ &padded, &entries }) |dict| {
        var region: [7 * values.len]u8 = undefined;
        var decoder = try encodings.RleDecoder.init(&packed_group, 8);
        try gatherDense(7, &region, dict, 3, &decoder, values.len);
        for (values, 0..) |index, slot| try std.testing.expectEqualSlices(u8, entries[@as(usize, index) * 7 ..][0..7], region[slot * 7 ..][0..7]);
    }
}

test "[unit] - [borrowed values]: a PLAIN step lends the page's values and a later step copies them" {
    var pages: TestPages = .of(.int32, false, false);
    defer pages.deinit(gpa);
    const values = [_]i32{ 7, -1, 300, 9 };
    const body = std.mem.sliceAsBytes(&values);
    for ([_]bool{ true, false }) |borrow| {
        pages.batch.clear();
        pages.borrow_values = borrow;
        try pages.start(gpa, dataHeader(values.len, .plain, body.len), body);
        try pages.take(gpa, 3);
        if (borrow) {
            try std.testing.expectEqual(body[0..12], pages.batch.borrowed_values.?);
            try std.testing.expectEqual(@as(usize, 0), pages.batch.value_bytes.items.len);
        } else try std.testing.expectEqual(@as(?[]const u8, null), pages.batch.borrowed_values);
        try pages.take(gpa, 1);
        try checkEnd(&pages.cursor);
        try std.testing.expectEqual(@as(?[]const u8, null), pages.batch.borrowed_values);
        try std.testing.expectEqualSlices(u8, body, pages.batch.valueBytes());
    }
}

const three_entries = [_]u8{ 2, 0, 0, 0, 'a', 'b', 0, 0, 0, 0, 3, 0, 0, 0, 'c', 'd', 'e' };
const three_entries_header = dictionaryHeader(3, .plain, three_entries.len);

fn fixedPages(nullable: bool, width: u32) TestPages {
    var pages: TestPages = .of(.fixed_len_byte_array, nullable, false);
    pages.column.type_length = @intCast(width);
    pages.batch.type_length = width;
    return pages;
}

test "[unit] - [fixed-width values]: lengths before the values are no part of them, in every kind of page" {
    const levels = sizedLevels(&levelRun(1, 2) ++ levelRun(0, 1) ++ levelRun(1, 1));
    const entries = [_]u8{ 4, 0, 0, 0, 4, 0, 0, 0 } ++ [_]u8{ 4, 0, 0, 0, 'A', 'B', 'C', 'D' } ++ [_]u8{ 4, 0, 0, 0, 'w', 'x', 'y', 'z' };
    const delta_lengths = [_]u8{ 0x80, 0x01, 4, 3, 8, 0, 0, 0, 0, 0 } ++ [_]u8{ 4, 0, 0, 0 } ++ "ABCDwxyz";
    const indices = [_]u8{ 2, 3, 0b00_10_01_00, 0 };
    const dense = "\x04\x00\x00\x00ABCDwxyz";
    const spaced = "\x04\x00\x00\x00ABCD\x00\x00\x00\x00wxyz";
    const Page = struct { encoding: metadata.Encoding, body: []const u8 };
    const forms = [_]Page{ .{ .encoding = .plain, .body = &entries }, .{ .encoding = .delta_length_byte_array, .body = delta_lengths }, .{ .encoding = .rle_dictionary, .body = &indices } };
    for (forms) |form| for (1..5) |step| for ([_]bool{ false, true }) |nullable| {
        var pages = fixedPages(nullable, 4);
        defer pages.deinit(gpa);
        pages.borrow_values = true;
        if (form.encoding == .rle_dictionary) try pages.readDictionary(gpa, dictionaryHeader(3, .plain, entries.len), &entries);
        const body = try std.mem.concat(gpa, u8, &.{ if (nullable) &levels else "", form.body });
        defer gpa.free(body);
        try pages.read(gpa, dataHeader(if (nullable) 4 else 3, form.encoding, body.len), body, step);
        try std.testing.expectEqualSlices(u8, if (nullable) spaced else dense, pages.batch.valueBytes());
    };
}

test "[failure] - [fixed-width values]: a length that is not the width is corrupt" {
    const entries = [_]u8{ 2, 0, 0, 0, 'a', 'b' } ++ [_]u8{ 3, 0, 0, 0, 'c', 'd' } ++ [_]u8{ 2, 0, 0, 0, 'e', 'f' };
    var pages = fixedPages(false, 2);
    defer pages.deinit(gpa);
    try std.testing.expectError(error.CorruptPage, pages.readDictionary(gpa, dictionaryHeader(3, .plain, entries.len), &entries));
    try std.testing.expectError(error.CorruptPage, pages.read(gpa, dataHeader(3, .plain, entries.len), &entries, 3));
    const delta_lengths = [_]u8{ 0x80, 0x01, 4, 2, 6, 0, 0, 0, 0, 0 } ++ "abcdef";
    try std.testing.expectError(error.CorruptPage, pages.read(gpa, dataHeader(2, .delta_length_byte_array, delta_lengths.len), delta_lengths, 2));
}

test "[edge] - [fixed-width values]: values that look like a length stay values" {
    var pages = fixedPages(false, 1);
    defer pages.deinit(gpa);
    const padded = [_]u8{ 1, 0 } ++ fastparquet_padding;
    try pages.read(gpa, dataHeader(2, .plain, padded.len), &padded, 2);
    try std.testing.expectEqualSlices(u8, padded[0..2], pages.batch.valueBytes());

    var wide = fixedPages(false, 4);
    defer wide.deinit(gpa);
    const widths = [_]u8{ 4, 0, 0, 0, 4, 0, 0, 0 };
    try wide.read(gpa, dataHeader(2, .plain, widths.len), &widths, 2);
    try std.testing.expectEqualSlices(u8, &widths, wide.batch.valueBytes());
    try wide.readDictionary(gpa, dictionaryHeader(2, .plain, widths.len + fastparquet_padding.len), &(widths ++ fastparquet_padding));
    try std.testing.expectEqualSlices(u8, &widths, wide.scratch.dict_values.items);
}

fn readWindow(pages: *TestPages, allocator: std.mem.Allocator, step: usize) Error!void {
    const indices_0_2_1 = [_]u8{ 2, 3, 24, 0 };
    const third_is_null = sizedLevels(&(levelRun(1, 2) ++ levelRun(0, 1) ++ levelRun(1, 1))) ++ indices_0_2_1;
    const plain_x_and_yz = sizedLevels(&levelRun(1, 2)) ++ [_]u8{ 1, 0, 0, 0, 'x', 2, 0, 0, 0, 'y', 'z' };
    try pages.readDictionary(allocator, three_entries_header, &three_entries);
    try pages.read(allocator, dataHeader(4, .rle_dictionary, third_is_null.len), &third_is_null, step);
    try pages.read(allocator, dataHeader(2, .plain, plain_x_and_yz.len), &plain_x_and_yz, step);
}

test "[unit] - [dictionary output]: one window dictionary holds dictionary and PLAIN pages, whatever the steps" {
    for ([_]usize{ 6, 1 }) |step| {
        var pages: TestPages = .of(.byte_array, true, true);
        defer pages.deinit(gpa);
        try readWindow(&pages, gpa, step);
        const batch = &pages.batch;
        try std.testing.expectEqualSlices(u32, &.{ 0, 1, 0, 2, 3, 4 }, batch.dictionaryIndices());
        const lengths_and_indices = [_]u32{ 0, 2 + 4, 5 + 8, 5 + 12, 5 + 16, 6 + 20, 8 + 24 };
        try std.testing.expectEqualSlices(u32, &lengths_and_indices, batch.offsets.items);
        try std.testing.expectEqualSlices(u32, &.{ 0, 2, 5, 5, 6, 8 }, batch.dict_offsets.items);
        try std.testing.expectEqualStrings("abcdexyz", batch.bytes.items);
        try std.testing.expect(batch.isNull(2) and !batch.isNull(3));
        for ([_]usize{ 1, 2, 3, 6 }, [_]usize{ 1, 2, 2, 5 }) |rows, entries| try std.testing.expectEqual(entries, batch.dictionaryLen(rows));
    }
}

test "[unit] - [dictionary output]: an all-null page references no entry" {
    var pages: TestPages = .of(.byte_array, true, true);
    defer pages.deinit(gpa);
    try pages.readDictionary(gpa, three_entries_header, &three_entries);
    const nulls = sizedLevels(&levelRun(0, 3));
    try pages.read(gpa, dataHeader(3, .rle_dictionary, nulls.len), &nulls, 3);
    try std.testing.expectEqual(@as(usize, 3), pages.batch.value_count);
    try std.testing.expectEqual(@as(usize, 0), pages.batch.dictionaryLen(3));
    try std.testing.expectEqualSlices(u32, &.{ 0, 0, 0 }, pages.batch.dictionaryIndices());
    try std.testing.expectEqual(@as(usize, 1), pages.batch.dict_offsets.items.len);
}

test "[failure] - [dictionary output]: an index bit width past 32 is corrupt even when every value is null" {
    var pages: TestPages = .of(.byte_array, true, true);
    defer pages.deinit(gpa);
    try pages.readDictionary(gpa, three_entries_header, &three_entries);
    const index_width = 204;
    const nulls = sizedLevels(&levelRun(0, 3)) ++ [_]u8{index_width};
    try std.testing.expectError(error.CorruptPage, pages.read(gpa, dataHeader(3, .rle_dictionary, nulls.len), &nulls, 3));
}

test "[failure] - [pages]: an uncompressed page whose header gives another size is corrupt" {
    var pages: TestPages = .of(.byte_array, true, true);
    defer pages.deinit(gpa);
    try pages.readDictionary(gpa, three_entries_header, &three_entries);
    const nulls = sizedLevels(&levelRun(0, 3));
    try std.testing.expectError(error.CorruptPage, pages.read(gpa, dataHeader(3, .rle_dictionary, nulls.len + 1), &nulls, 3));
    const levels = levelRun(0, 3);
    const v2: metadata.PageHeader = .{ .page_type = .data_page_v2, .uncompressed_size = levels.len + 1, .compressed_size = levels.len, .data_v2 = .{ .num_values = 3, .num_nulls = 3, .num_rows = 3, .encoding = .rle_dictionary, .definition_levels_byte_length = levels.len, .repetition_levels_byte_length = 0, .is_compressed = false } };
    try std.testing.expectError(error.CorruptPage, pages.read(gpa, v2, &levels, 3));
}

test "[unit] - [dictionary output]: a new chunk dictionary replaces the previous mapping" {
    var pages: TestPages = .of(.byte_array, true, true);
    defer pages.deinit(gpa);
    try readWindow(&pages, gpa, 6);
    pages.batch.clear();
    pages.column.max_definition_level = 0;
    const only_q = [_]u8{ 1, 0, 0, 0, 'q' };
    try pages.readDictionary(gpa, dictionaryHeader(1, .plain, only_q.len), &only_q);
    const two_of_index_0 = [_]u8{1} ++ levelRun(0, 2);
    try pages.read(gpa, dataHeader(2, .rle_dictionary, two_of_index_0.len), &two_of_index_0, 2);
    try std.testing.expectEqualSlices(u32, &.{ 0, 0 }, pages.batch.dictionaryIndices());
    try std.testing.expectEqualStrings("q", pages.batch.bytes.items);
}

test "[failure] - [dictionary output]: an index past the chunk dictionary is corrupt" {
    var pages: TestPages = .of(.byte_array, false, true);
    defer pages.deinit(gpa);
    try pages.readDictionary(gpa, three_entries_header, &three_entries);
    const index_3 = [_]u8{2} ++ levelRun(3, 1);
    try std.testing.expectError(error.CorruptPage, pages.read(gpa, dataHeader(1, .rle_dictionary, index_3.len), &index_3, 1));
}

test "[failure] - [dictionary output]: the window survives every allocation failure" {
    const window = struct {
        fn read(allocator: std.mem.Allocator) !void {
            var pages: TestPages = .of(.byte_array, true, true);
            defer pages.deinit(allocator);
            try readWindow(&pages, allocator, 3);
        }
    };
    try std.testing.checkAllAllocationFailures(gpa, window.read, .{});
}

test "[unit] - [dictionary page]: a dictionary stays in one buffer, stored or compressed" {
    const as_one_literal = [_]u8{ three_entries.len, (three_entries.len - 1) << 2 } ++ three_entries;
    for ([_]metadata.Codec{ .snappy, .uncompressed }, [_][]const u8{ &as_one_literal, &three_entries }) |compression, body| {
        var pages: TestPages = .of(.byte_array, false, false);
        defer pages.deinit(gpa);
        pages.compression = compression;
        try pages.readDictionary(gpa, three_entries_header, body);
        try std.testing.expectEqualStrings("abcde", pages.scratch.dict_values.items);
        try std.testing.expectEqualSlices(u32, &.{ 2, 2, 5 }, pages.scratch.dict_ends.items);
        try std.testing.expectEqual(three_entries.len + encodings.copy_window, pages.scratch.dict_values.capacity);
        try std.testing.expectEqual(@as(usize, 0), pages.scratch.decompressed.capacity);
    }
}

fn testLimits(shared: *Shared) Limits {
    return .{ .max_stored_page_bytes = 1 << 20, .max_header_bytes = 1 << 10, .max_decode_bytes = 1 << 20, .shared = shared };
}

test "[unit] - [page reader]: a seek reads the index and dictionary pages before the first location" {
    const writer_mod = @import("writer.zig");
    const index_page_header = [_]u8{ 0x15, 0x02, 0x15, 0x08, 0x15, 0x08, 0x3c, 0x00, 0x00 };
    const index_page = index_page_header ++ [_]u8{ 0xde, 0xad, 0xbe, 0xef };
    var values: reader_mod.ColumnChunk = .{ .physical_type = .int32, .len = 8, .value_count = 8, .row_count = 8 };
    defer values.deinit(gpa);
    try values.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i32{ 1, 2, 3, 4, 5, 6, 7, 8 }));
    for ([_]writer_mod.DictionaryPolicy{ .off, .all }) |dictionary| {
        var out: std.Io.Writer.Allocating = .init(gpa);
        defer out.deinit();
        var writer = try writer_mod.Writer.init(gpa, &out.writer, &.{.{ .name = "v", .physical_type = .int32, .nullable = false }}, .{ .dictionary = dictionary, .page_index = false });
        defer writer.deinit();
        try writer.writeBatch(&.{.{ .batch = &values, .offset = 0, .len = 8 }});
        try writer.finish();
        const file = out.written();
        var original = try reader_mod.openBuffer(gpa, file, .{});
        defer original.deinit();
        const chunk = original.metadata.row_groups[0].columns[0];
        try std.testing.expectEqual(dictionary == .all, chunk.dictionary_page_offset != null);
        const start: usize = @intCast(chunk.dictionary_page_offset orelse chunk.data_page_offset);
        const with_index_page = try std.mem.concat(gpa, u8, &.{ file[0..start], &index_page, file[start..] });
        defer gpa.free(with_index_page);
        var reader = try reader_mod.openBuffer(gpa, with_index_page, .{});
        defer reader.deinit();
        const moved = &reader.metadata.row_groups[0].columns[0];
        moved.total_compressed_size += index_page.len;
        if (moved.dictionary_page_offset != null) moved.data_page_offset += index_page.len;

        var pages = try PageReader.init(&reader, 0, 0);
        defer pages.deinit();
        const limits = testLimits(&reader.shared);
        const locations = [_]metadata.PageLocation{.{ .offset = chunk.data_page_offset + index_page.len, .compressed_size = 0, .first_row = 0 }};
        try std.testing.expectEqual(@as(u64, 3), try pages.seek(limits, &locations, 8, 3, 8));
        try pages.readWindow(limits, 8);
        try std.testing.expectEqualSlices(u8, values.valueBytes(), pages.batch.valueBytes());

        pages.rewind();
        const after_the_data_page = [_]metadata.PageLocation{.{ .offset = @intCast(with_index_page.len), .compressed_size = 0, .first_row = 0 }};
        try std.testing.expectError(error.CorruptPage, pages.seek(limits, &after_the_data_page, 8, 3, 8));
    }
}

fn writeOnePage(dir: std.Io.Dir, name: []const u8, values: *const ColumnChunk) !std.Io.File {
    const writer_mod = @import("writer.zig");
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    const field: writer_mod.Field = .{ .name = "v", .physical_type = values.physical_type, .type_length = values.type_length, .nullable = false };
    var writer = try writer_mod.Writer.init(gpa, &out.writer, &.{field}, .{ .compression = .snappy, .dictionary = .off, .max_page_rows = values.len });
    defer writer.deinit();
    try writer.writeBatch(&.{.{ .batch = values, .offset = 0, .len = values.len }});
    try writer.finish();
    try dir.writeFile(std.testing.io, .{ .sub_path = name, .data = out.written() });
    return dir.openFile(std.testing.io, name, .{});
}

test "[unit] - [page reader]: a large Snappy page is never held whole, stored or decompressed" {
    const rows = 40_000;
    var values: ColumnChunk = .{ .physical_type = .int64, .len = rows, .value_count = rows, .row_count = rows };
    defer values.deinit(gpa);
    var prng: std.Random.DefaultPrng = .init(1);
    prng.random().bytes(try values.value_bytes.addManyAsSlice(gpa, rows * 8));
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try writeOnePage(tmp.dir, "page.parquet", &values);
    defer file.close(std.testing.io);
    var reader = try reader_mod.openFile(gpa, std.testing.io, file, .{});
    defer reader.deinit();

    var pages = try PageReader.init(&reader, 0, 0);
    defer pages.deinit();
    var read: usize = 0;
    while (pages.pending() > 0) {
        try pages.readWindow(testLimits(&reader.shared), rows);
        read += pages.batch.len;
        try std.testing.expect(pages.scratch.decompressed.capacity <= snappy.window_capacity and reader.shared.stored.capacity <= piece_bytes);
    }
    try std.testing.expectEqual(@as(usize, rows), read);
}

test "[unit] - [page reader]: a large Snappy page leaves out the lengths before its fixed-width values" {
    const rows = 40_000;
    var stored: ColumnChunk = .{ .physical_type = .fixed_len_byte_array, .type_length = 12, .len = rows, .value_count = rows, .row_count = rows };
    defer stored.deinit(gpa);
    for (0..rows) |i| {
        try stored.value_bytes.appendSlice(gpa, &.{ 8, 0, 0, 0 });
        try stored.value_bytes.appendSlice(gpa, std.mem.asBytes(&std.mem.nativeToLittle(u64, i)));
    }
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try writeOnePage(tmp.dir, "lengths.parquet", &stored);
    defer file.close(std.testing.io);
    var reader = try reader_mod.openFile(gpa, std.testing.io, file, .{});
    defer reader.deinit();

    var pages = try PageReader.init(&reader, 0, 0);
    defer pages.deinit();
    pages.chunk.column.type_length = 8;
    var read: u64 = 0;
    while (pages.pending() > 0) {
        try pages.readWindow(testLimits(&reader.shared), 1000);
        const values = pages.batch.valueBytes();
        for (0..pages.batch.len) |i| try std.testing.expectEqual(read + i, std.mem.readInt(u64, values[8 * i ..][0..8], .little));
        read += pages.batch.len;
        try std.testing.expect(pages.scratch.decompressed.capacity <= snappy.window_capacity);
    }
    try std.testing.expectEqual(@as(u64, rows), read);
}
