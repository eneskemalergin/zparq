//! Decodes the pages of a column chunk into a `ColumnChunk`: the steps of a page, their kernels,
//! and the `PageReader` that every read goes through, that of a whole chunk too. Internal.
//!
//! A page decodes in steps, so a leaf holds the values that its caller asked for and not those of a
//! whole page. `startDataPage` checks a page and sets a `Cursor` to its first entry, and
//! `decodeEntries` appends the next ones to the batch. Not even the body of a large Snappy page is
//! held whole: it is read through a window. The dictionary stays in `Scratch` for the chunk.
//!
//! A `PageReader` borrows its reader and keeps its buffers from page to page and from chunk to
//! chunk. Limits come with each call, so that the leaves of a stream can share one budget.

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
    borrow_values: bool = false,
};

const DecodeBuffer = std.array_list.Aligned(u8, .@"16");

const DictSlot = struct { index: u32 = 0, stamp: u32 = 0 };

pub const Scratch = struct {
    decompressed: DecodeBuffer = .empty,
    level_bytes: std.ArrayList(u8) = .empty,
    slides: bool = false,
    indices: std.ArrayList(u32) = .empty,
    levels: std.ArrayList(u16) = .empty,
    bitmap: std.ArrayList(u8) = .empty,
    dict_values: DecodeBuffer = .empty,
    dict_ends: std.ArrayList(u32) = .empty,
    dict_count: usize = 0,
    dict_map: std.ArrayList(DictSlot) = .empty,
    dict_generation: u32 = 1,
    previous: std.ArrayList(u8) = .empty,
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

    pub fn renumberDictionary(scratch: *Scratch) void {
        scratch.dict_generation +%= 1;
        if (scratch.dict_generation == 0) {
            @memset(scratch.dict_map.items, .{});
            scratch.dict_generation = 1;
        }
    }

    pub fn swapStep(scratch: *Scratch, other: *Scratch) void {
        std.mem.swap(@TypeOf(scratch.indices), &scratch.indices, &other.indices);
        std.mem.swap(@TypeOf(scratch.levels), &scratch.levels, &other.levels);
        std.mem.swap(@TypeOf(scratch.bitmap), &scratch.bitmap, &other.bitmap);
        std.mem.swap(@TypeOf(scratch.temp_bytes), &scratch.temp_bytes, &other.temp_bytes);
        std.mem.swap(@TypeOf(scratch.temp_ends), &scratch.temp_ends, &other.temp_ends);
    }

    pub fn stepBytes(scratch: *const Scratch) u128 {
        var used: u128 = 0;
        inline for (.{ scratch.indices, scratch.levels, scratch.bitmap, scratch.temp_bytes, scratch.temp_ends }) |list| {
            used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
        }
        return used;
    }
};

pub fn retainedBytes(batch: *const ColumnChunk, scratch: *const Scratch) u128 {
    var used: u128 = batchBytes(batch) + dictionaryBytes(batch);
    inline for (.{ scratch.decompressed, scratch.level_bytes, scratch.indices, scratch.levels, scratch.bitmap, scratch.dict_values, scratch.dict_ends, scratch.dict_map, scratch.previous, scratch.temp_bytes, scratch.temp_ends }) |list| {
        used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
    }
    return used;
}

pub fn batchBytes(batch: *const ColumnChunk) u128 {
    var used: u128 = 0;
    inline for (.{ batch.validity_bits, batch.value_bytes, batch.offsets, batch.bytes, batch.def_levels, batch.rep_levels }) |list| {
        used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
    }
    return used;
}

pub fn dictionaryBytes(batch: *const ColumnChunk) u128 {
    return @as(u128, batch.dict_offsets.capacity) * @sizeOf(u32);
}

const Context = struct {
    allocator: std.mem.Allocator,
    scratch_allocator: std.mem.Allocator,
    scratch: *Scratch,
    column: Column,
    compression: metadata.Codec,
    options: Options,
    pieces: ?codec.Pieces = null,
    stored: ?snappy.WindowSource = null,
};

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

const Cursor = struct {
    left: usize = 0,
    encoding: metadata.Encoding = .plain,
    rep: Levels = .none,
    def: Levels = .none,
    body: []const u8 = &.{},
    pos: usize = 0,
    plain_bits: bool = false,
    present_done: usize = 0,
    present_total: usize = 0,
    indices: ?encodings.RleDecoder = null,
    values: encodings.DeltaDecoder = .{ .src = &.{} },
    lengths: encodings.DeltaDecoder = .{ .src = &.{} },
    prefixes: encodings.DeltaDecoder = .{ .src = &.{} },
    data_pos: usize = 0,
    window: ?snappy.Window = null,
    values_at: usize = 0,
};

const window_from = 128 * 1024;

const window_step = 4096;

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

fn checkTrailingPage(header: metadata.PageHeader) Error!void {
    switch (header.page_type) {
        .index_page => {},
        .data_page, .data_page_v2 => if (header.valueCount() != 0) return error.CorruptPage,
        else => return error.CorruptPage,
    }
}

fn checkPage(options: Options, header: metadata.PageHeader, payload: []const u8) Error!void {
    if (header.uncompressed_size > options.max_page_bytes) return error.PageTooLarge;
    if (options.verify_checksums and !metadata.checksumMatches(header, payload)) return error.PageChecksumMismatch;
}

fn setColumn(batch: *ColumnChunk, column: Column, layout: Layout) void {
    batch.physical_type = column.physical_type;
    batch.type_length = if (column.physical_type == .fixed_len_byte_array) @intCast(column.type_length) else 0;
    batch.max_definition_level = column.max_definition_level;
    batch.max_repetition_level = column.max_repetition_level;
    batch.element_definition_level = column.element_definition_level;
    batch.layout = layout;
}

fn decodeDictionary(ctx: Context, batch: *const ColumnChunk, header: metadata.PageHeader, payload: []const u8) Error!void {
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    decodeDictionaryInner(inner, header, payload, batch.dictionary) catch |err| return guard.map(err);
}

fn startDataPage(ctx: Context, batch: *const ColumnChunk, cursor: *Cursor, current: metadata.Page) Error!usize {
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    return startDataPageInner(inner, cursor, current) catch |err| return guard.map(err);
}

fn decodeEntries(ctx: Context, batch: *ColumnChunk, cursor: *Cursor, n: usize, previous: ?u16) Error!void {
    if (n > cursor.left) return error.CorruptPage;
    if (n == 0) return;
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    decodeEntriesInner(inner, batch, cursor, n, previous) catch |err| return guard.map(err);
}

const fastparquet_padding: [8]u8 = @splat(0);

fn finishDataPage(ctx: Context, batch: *ColumnChunk, cursor: *Cursor) Error!void {
    if (cursor.window == null) return checkEnd(cursor);
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    finishWindow(.{ .ctx = inner, .batch = batch, .cursor = cursor }) catch |err| return guard.map(err);
}

fn finishWindow(step: Step) Error!void {
    const window = &step.cursor.window.?;
    if (window.end < window.size) try keepLent(step);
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
                scratch.dict_values.items.len = try compactByteArrays(scratch.dict_values.items, scratch.dict_ends.items);
            }
            if (dictionary_output) {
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

noinline fn reachValues(step: Step, present: usize) Error!void {
    const cursor = step.cursor;
    try keepLent(step);
    if (cursor.encoding == .plain) {
        const width = step.batch.physical_type.fixedWidth(step.batch.type_length) orelse return;
        return moveWindow(step, cursor.pos, std.math.mul(usize, present, width) catch return error.CorruptPage);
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

fn decompress(ctx: Context, payload: []const u8, uncompressed_size: usize, buffer: *DecodeBuffer, spare: usize) Error![]const u8 {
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

fn takeRoom(allocator: std.mem.Allocator, buffer: anytype, count: usize) Error!void {
    buffer.clearRetainingCapacity();
    if (count <= buffer.capacity) return;
    if (memory.mayHoldHugePages(std.mem.sliceAsBytes(buffer.allocatedSlice()))) buffer.clearAndFree(allocator);
    try buffer.ensureTotalCapacityPrecise(allocator, count);
    memory.adviseHugePages(allocator, std.mem.sliceAsBytes(buffer.allocatedSlice()));
}

fn columnWidth(column: Column) usize {
    return column.physical_type.fixedWidth(std.math.cast(usize, column.type_length) orelse 0) orelse 0;
}

fn valueWidth(batch: *const ColumnChunk) Error!usize {
    return batch.physical_type.fixedWidth(batch.type_length) orelse switch (batch.physical_type) {
        .boolean, .byte_array => 0,
        else => error.UnsupportedPhysicalType,
    };
}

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

fn beginValues(ctx: Context, cursor: *Cursor, body: []const u8, encoding: metadata.Encoding, n: usize) Error!void {
    const column = ctx.column;
    cursor.body = body;
    cursor.encoding = encoding;
    switch (encoding) {
        .rle => {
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
            if (total_bytes != body.len) return error.CorruptPage;
        },
        else => {},
    }
}

fn checkRecords(ctx: Context, batch: *const ColumnChunk, cursor: *const Cursor, n: u64, records: u64) Error!void {
    const entries = std.math.cast(usize, n) orelse return error.CorruptPage;
    var guard: Guard = .{};
    const inner = try guard.enter(ctx, batch);
    var rep_copy = cursor.rep;
    const starts = countLevels(inner, &rep_copy, entries, ctx.column.max_repetition_level, 0) catch |err| return guard.map(err);
    if (starts != records) return error.CorruptPage;
}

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
    try ctx.scratch.indices.resize(ctx.scratch_allocator, ends.len);
    const prefixes = ctx.scratch.indices.items;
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
    if (!step.ctx.options.borrow_values or cursor.encoding != .plain or counts.slots != counts.present or batch.value_count != 0) return false;
    const width = batch.physical_type.fixedWidth(batch.type_length) orelse return false;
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
            try step.ctx.scratch.indices.resize(step.ctx.scratch_allocator, present);
            const indices = step.ctx.scratch.indices.items;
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
    const dense_ends = ends[0..present];
    switch (cursor.encoding) {
        .plain => try plainArrays(step, dense_ends, &batch.bytes),
        .delta_length_byte_array => try deltaLengthArrays(step, &batch.bytes, dense_ends),
        .delta_byte_array => try deltaArrays(step, &batch.bytes, dense_ends),
        .plain_dictionary, .rle_dictionary => if (present > 0) {
            if (ctx.scratch.dict_count == 0) return error.CorruptPage;
            const decoder = try indexDecoder(step);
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
    if (ctx.scratch.dict_count == 0) return error.CorruptPage;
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

fn gatherChunks(comptime width: usize, region: []u8, dict: []const u8, dict_count: usize, decoder: *encodings.RleDecoder, present: usize, validity: ?BitRange) Error!void {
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
        const mask = if (validity) |range| bits.load64(range.bits, range.start + i) & full else full;
        const n: usize = @popCount(mask);
        if (have - pos < n) {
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
    payloads: ?*std.ArrayList(u8) = null,
    ahead: ?*ReadAhead = null,
};

pub const ReadAhead = struct {
    bytes: std.ArrayList(u8) = .empty,
    start: u64 = 0,

    const size = 16 * 1024;

    pub fn deinit(ahead: *ReadAhead, allocator: std.mem.Allocator) void {
        ahead.bytes.deinit(allocator);
        ahead.* = undefined;
    }

    fn at(ahead: *const ReadAhead, offset: u64) []const u8 {
        if (offset < ahead.start or offset - ahead.start >= ahead.bytes.items.len) return &.{};
        return ahead.bytes.items[@intCast(offset - ahead.start)..];
    }
};

pub const ReadError = reader_mod.ReadError;

pub const PageReader = struct {
    reader: *const reader_mod.Reader,
    allocator: std.mem.Allocator,
    column: metadata.Column,
    compression: metadata.Codec,
    pos: u64,
    start: u64,
    declared: u64,
    end: u64,
    ahead_end: u64,
    remaining: u64,
    total: u64,
    scratch: Scratch = .{},
    cursor: Cursor = .{},
    batch: reader_mod.ColumnChunk = .{},
    stored: std.ArrayList(u8) = .empty,
    header_bytes: std.ArrayList(u8) = .empty,
    stored_at: u64 = 0,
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

    pub fn seek(pages: *PageReader, limits: Limits, locations: []const metadata.PageLocation, rows: u64, row: u64, end: u64) ReadError!u64 {
        if (locations.len == 0 or row >= end or end > rows) return error.InvalidMetadata;
        pages.rewind();
        const first_offset: u64 = @intCast(locations[0].offset);
        const held = pages.held_dictionary;
        if (held != null and held.?.start == pages.start and held.?.data == first_offset) {
            pages.scratch.dict_count = held.?.count;
            pages.seen_dictionary = true;
        } else if (pages.start < first_offset) {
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
        const first = countBelow(locations, row + 1) - 1;
        const stop = countBelow(locations, end);
        const first_row: u64 = @intCast(locations[first].first_row);
        pages.next_page = first;
        pages.stop_page = stop;
        if (pages.column.max_repetition_level == 0) pages.remaining = pages.total - first_row;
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
        if (pages.column.max_repetition_level == 0) pages.remaining = pages.total - first_row;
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

    fn inPieces(pages: *const PageReader, header: metadata.PageHeader) bool {
        if (!codec.readsPieces(pages.compression) or header.compressed_size <= piece_bytes) return false;
        return header.page_type == .data_page or header.page_type == .dictionary_page;
    }

    fn payloadBuffer(pages: *PageReader, header: metadata.PageHeader, limits: Limits) *std.ArrayList(u8) {
        const shared = limits.payloads orelse return &pages.stored;
        const transient = header.page_type == .dictionary_page or (header.page_type == .data_page and pages.compression != .uncompressed);
        return if (transient) shared else &pages.stored;
    }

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

const StoredReader = struct {
    pages: *PageReader,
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

const PieceReader = struct {
    pages: *PageReader,
    buffer: []u8,
    pos: u64,
    left: usize,
    held: usize = 0,
    crc: ?u32,
    failure: ?reader_mod.ReadError = null,

    fn init(pages: *PageReader, header: metadata.PageHeader, buffer: []u8) PieceReader {
        const checked = pages.reader.options.verify_checksums and header.crc != null;
        return .{ .pages = pages, .buffer = buffer, .pos = pages.pos, .left = header.compressed_size, .crc = if (checked) codec.crc32_of_nothing else null };
    }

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

    fn check(source: *PieceReader, header: metadata.PageHeader) ReadError!void {
        if (source.failure) |failure| return failure;
        if (source.crc == null) return;
        while (source.left > 0) _ = next(source, 0) orelse return source.failure.?;
        if (source.crc.? != header.crc.?) return error.PageChecksumMismatch;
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

fn wholeLimits(reader: *const reader_mod.Reader) Limits {
    return .{
        .max_stored_page_bytes = reader.options.max_uncompressed_page_bytes,
        .max_header_bytes = reader.options.max_header_bytes,
        .max_decode_bytes = reader.options.max_decode_bytes orelse reader_mod.default_column_decode_bytes,
    };
}

// --- Tests ---

test "[failure] - [dictionary page]: rejects impossible entry counts before allocating offsets" {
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
    const alp: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 1, .compressed_size = 1, .data = .{ .num_values = 1, .encoding = .alp, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    const dictionary_data: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 1, .compressed_size = 1, .data = .{ .num_values = 1, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    var cursor: Cursor = .{};
    try std.testing.expectError(error.UnsupportedEncoding, startDataPage(ctx, &batch, &cursor, .{ .header = alp, .payload = &.{0}, .offset = 0 }));
    try std.testing.expectError(error.UnsupportedEncoding, startDataPage(ctx, &batch, &cursor, .{ .header = dictionary_data, .payload = &.{0}, .offset = 0 }));
    for ([_]metadata.Encoding{ .plain, .plain_dictionary }) |encoding| {
        const page_header: metadata.PageHeader = .{ .page_type = .dictionary_page, .uncompressed_size = 1, .compressed_size = 1, .dictionary = .{ .num_values = 8, .encoding = encoding } };
        try std.testing.expectError(error.UnsupportedEncoding, decodeDictionary(ctx, &batch, page_header, &.{0}));
    }
}

test "[failure] - [compression]: rejects unavailable codecs before allocating page output" {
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
    const before = list.items.ptr;
    _ = try addSlice(std.testing.allocator, &list, 78);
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
    const gpa = std.testing.allocator;
    var batch: ColumnChunk = .{};
    defer batch.deinit(gpa);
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

    var short = try encodings.RleDecoder.init(&body, 2);
    try std.testing.expectError(error.CorruptPage, gatherDense(4, &region, std.mem.sliceAsBytes(dict[0..2]), 2, &short, expected.len));
}

test "[failure] - [decode]: an index equal to the dictionary's size is corrupt in a run and in a packed group" {
    const dict = [_]i32{ 10, 20, 30 };
    var out: [8]i32 = undefined;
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
    const entries = [_]u8{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21 };
    var padded: [32]u8 = @splat(0);
    @memcpy(padded[0..entries.len], &entries);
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
const dictionary_test_rle_body = [_]u8{ 6, 0, 0, 0, 4, 1, 2, 0, 2, 1, 2, 3, 24, 0 };
const dictionary_test_rle_header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 14, .compressed_size = 14, .data = .{ .num_values = 4, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
const dictionary_test_plain_body = [_]u8{ 2, 0, 0, 0, 4, 1, 1, 0, 0, 0, 'x', 2, 0, 0, 0, 'y', 'z' };
const dictionary_test_plain_header: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = 17, .compressed_size = 17, .data = .{ .num_values = 2, .encoding = .plain, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };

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
    const body = [_]u8{ 2, 0, 0, 0, 6, 0 };
    const v1: metadata.PageHeader = .{ .page_type = .data_page, .uncompressed_size = body.len + 1, .compressed_size = body.len, .data = .{ .num_values = 3, .encoding = .rle_dictionary, .definition_level_encoding = .rle, .repetition_level_encoding = .rle } };
    try std.testing.expectError(error.CorruptPage, decodeDictionaryTestPage(ctx, &batch, v1, &body, 3));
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
    batch.clear();
    scratch.dict_count = 0;
    const ctx: Context = .{ .allocator = gpa, .scratch_allocator = gpa, .scratch = &scratch, .column = dictionary_test_required, .compression = .uncompressed, .options = .{} };
    const dict_body = [_]u8{ 1, 0, 0, 0, 'q' };
    const dict_header: metadata.PageHeader = .{ .page_type = .dictionary_page, .uncompressed_size = 5, .compressed_size = 5, .dictionary = .{ .num_values = 1, .encoding = .plain } };
    try decodeDictionary(ctx, &batch, dict_header, &dict_body);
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

const test_index_page = [_]u8{
    0x15, 0x02,
    0x15, 0x08,
    0x15, 0x08,
    0x3c, 0x00,
    0x00, 0xde,
    0xad, 0xbe,
    0xef,
};

test "[unit] - [page reader]: a seek reads the index and dictionary pages before the first location" {
    const gpa = std.testing.allocator;
    const writer_mod = @import("writer.zig");
    var values: reader_mod.ColumnChunk = .{ .physical_type = .int32, .len = 8, .value_count = 8, .row_count = 8 };
    defer values.deinit(gpa);
    try values.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i32{ 1, 2, 3, 4, 5, 6, 7, 8 }));
    const limits: Limits = .{ .max_stored_page_bytes = 1 << 20, .max_header_bytes = 1 << 10, .max_decode_bytes = 1 << 20 };
    for ([_]writer_mod.DictionaryPolicy{ .off, .all }) |dictionary| {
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
