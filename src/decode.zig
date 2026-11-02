//! Decodes one column chunk into a `Batch`.
//!
//! This is the only code that turns page bytes into values. It walks the
//! chunk's pages in order: at most one dictionary page before any data page,
//! then v1 and v2 data pages. Index pages are skipped. Values decode densely
//! into the batch; a spaced batch then expands each page's values in place,
//! from the back, to one slot per level entry.

const std = @import("std");

const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const codec = @import("codec.zig");
const dictionary = @import("encoding/dictionary.zig");
const delta = @import("encoding/delta.zig");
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

/// Decode buffers reused across chunks.
pub const Scratch = struct {
    decompressed: std.ArrayList(u8) = .empty,
    indices: std.ArrayList(u32) = .empty,
    levels: std.ArrayList(u16) = .empty,
    bitmap: std.ArrayList(u8) = .empty,
    dict_values: std.array_list.Aligned(u8, .@"16") = .empty,
    dict_ends: std.ArrayList(u32) = .empty,
    dict_count: usize = 0,
    codec: codec.Scratch = .{},

    pub fn deinit(scratch: *Scratch, allocator: std.mem.Allocator) void {
        scratch.codec.deinit(allocator);
        scratch.decompressed.deinit(allocator);
        scratch.indices.deinit(allocator);
        scratch.levels.deinit(allocator);
        scratch.bitmap.deinit(allocator);
        scratch.dict_values.deinit(allocator);
        scratch.dict_ends.deinit(allocator);
        scratch.* = undefined;
    }
};

pub const Chunk = struct {
    /// Stored bytes from the chunk's first page to its end.
    bytes: []const u8,
    column: Column,
    codec: metadata.Codec,
    num_values: u64,
};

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
    if (options.max_decode_bytes == std.math.maxInt(usize)) {
        return decodePages(allocator, scratch_allocator, scratch, chunk, layout, options, batch);
    }
    var used: u128 = 0;
    inline for (.{ batch.validity_bits, batch.value_bytes, batch.offsets, batch.bytes, batch.def_levels, batch.rep_levels, scratch.decompressed, scratch.indices, scratch.levels, scratch.bitmap, scratch.dict_values, scratch.dict_ends, scratch.codec.window }) |list| {
        used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
    }
    if (used > options.max_decode_bytes) return error.DecodeTooLarge;
    var budget: DecodeBudget = .{ .used = @intCast(used), .limit = options.max_decode_bytes };
    var output_allocator: BudgetAllocator = .{ .backing = allocator, .budget = &budget };
    var work_allocator: BudgetAllocator = .{ .backing = scratch_allocator, .budget = &budget };
    decodePages(output_allocator.allocator(), work_allocator.allocator(), scratch, chunk, layout, options, batch) catch |err| {
        return if (err == error.OutOfMemory and budget.denied) error.DecodeTooLarge else err;
    };
}

/// Decodes one page while retaining the chunk dictionary in `scratch`.
/// The caller validates page order and keeps the dictionary until the chunk ends.
pub fn decodePage(allocator: std.mem.Allocator, scratch: *Scratch, column: Column, compression: metadata.Codec, current: page.Page, options: Options, batch: *Batch) Error!void {
    var used: u128 = 0;
    inline for (.{ batch.validity_bits, batch.value_bytes, batch.offsets, batch.bytes, batch.def_levels, batch.rep_levels, scratch.decompressed, scratch.indices, scratch.levels, scratch.bitmap, scratch.dict_values, scratch.dict_ends, scratch.codec.window }) |list| {
        used += @as(u128, list.capacity) * @sizeOf(@TypeOf(list.items[0]));
    }
    if (used > options.max_decode_bytes) return error.DecodeTooLarge;
    var budget: DecodeBudget = .{ .used = @intCast(used), .limit = options.max_decode_bytes };
    var bounded: BudgetAllocator = .{ .backing = allocator, .budget = &budget };
    const alloc = if (options.max_decode_bytes == std.math.maxInt(usize)) allocator else bounded.allocator();
    decodeSinglePage(alloc, scratch, column, compression, current, options, batch) catch |err| {
        return if (err == error.OutOfMemory and budget.denied) error.DecodeTooLarge else err;
    };
}

fn decodeSinglePage(allocator: std.mem.Allocator, scratch: *Scratch, column: Column, compression: metadata.Codec, current: page.Page, options: Options, batch: *Batch) Error!void {
    const header = current.header;
    if (header.uncompressed_size > options.max_page_bytes) return error.PageTooLarge;
    if (options.verify_checksums and !page.checksumMatches(header, current.payload)) return error.PageChecksumMismatch;
    const entries: usize = switch (header.page_type) {
        .data_page => header.data.?.num_values,
        .data_page_v2 => header.data_v2.?.num_values,
        .dictionary_page, .index_page => 0,
        else => return error.UnsupportedPage,
    };
    switch (column.physical_type) {
        .boolean, .int32, .int64, .int96, .float, .double, .byte_array, .fixed_len_byte_array => {},
        else => return error.UnsupportedPhysicalType,
    }
    reset(batch, column, .spaced);
    try reserve(allocator, batch, entries);
    var decoder: PageDecoder = .{
        .allocator = allocator,
        .scratch_allocator = allocator,
        .scratch = scratch,
        .chunk = .{ .bytes = current.payload, .column = column, .codec = compression, .num_values = entries },
        .batch = batch,
        .entries = entries,
        .check_first_row = false,
    };
    switch (header.page_type) {
        .dictionary_page => try decoder.dictionaryPage(header, current.payload),
        .data_page => try decoder.dataPageV1(header, current.payload),
        .data_page_v2 => try decoder.dataPageV2(header, current.payload),
        .index_page => {},
        else => unreachable,
    }
    finish(batch);
}

fn decodePages(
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
    const column = chunk.column;
    reset(batch, column, layout);
    try reserve(allocator, batch, entries);
    scratch.dict_count = 0;

    var decoder: PageDecoder = .{
        .allocator = allocator,
        .scratch_allocator = scratch_allocator,
        .scratch = scratch,
        .chunk = chunk,
        .batch = batch,
        .entries = entries,
    };
    var pages: page.Iterator = .{ .bytes = chunk.bytes };
    var seen_data_page = false;
    while (batch.len < entries) {
        const current = (try pages.next()) orelse return error.Truncated;
        const header = current.header;
        if (header.uncompressed_size > options.max_page_bytes) return error.PageTooLarge;
        if (options.verify_checksums and !page.checksumMatches(header, current.payload)) {
            return error.PageChecksumMismatch;
        }
        switch (header.page_type) {
            .dictionary_page => {
                if (seen_data_page or scratch.dict_count != 0) return error.CorruptPage;
                try decoder.dictionaryPage(header, current.payload);
            },
            .data_page => {
                seen_data_page = true;
                try decoder.dataPageV1(header, current.payload);
            },
            .data_page_v2 => {
                seen_data_page = true;
                try decoder.dataPageV2(header, current.payload);
            },
            .index_page => {},
            _ => return error.UnsupportedPage,
        }
    }
    finish(batch);
}

fn reset(batch: *Batch, column: Column, layout: Layout) void {
    batch.physical_type = column.physical_type;
    batch.type_length = if (column.physical_type == .fixed_len_byte_array) @intCast(column.type_length) else 0;
    batch.max_definition_level = column.max_definition_level;
    batch.max_repetition_level = column.max_repetition_level;
    batch.element_definition_level = column.element_definition_level;
    batch.layout = layout;
    batch.len = 0;
    batch.null_count = 0;
    batch.value_count = 0;
    batch.null_slots = 0;
    batch.row_count = 0;
    batch.validity_bits.clearRetainingCapacity();
    batch.value_bytes.clearRetainingCapacity();
    batch.offsets.clearRetainingCapacity();
    batch.bytes.clearRetainingCapacity();
    batch.def_levels.clearRetainingCapacity();
    batch.rep_levels.clearRetainingCapacity();
}

fn reserve(allocator: std.mem.Allocator, batch: *Batch, entries: usize) Error!void {
    const bitmap_len = entries / 8 + 1;
    if (batch.max_definition_level > 0 and batch.layout == .spaced) {
        try batch.validity_bits.ensureTotalCapacity(allocator, bitmap_len);
    }
    switch (batch.physical_type) {
        .boolean => try batch.value_bytes.ensureTotalCapacity(allocator, bitmap_len),
        .byte_array => try batch.offsets.ensureTotalCapacity(allocator, entries + 1),
        else => {
            const width = valueWidth(batch);
            const len = std.math.mul(usize, entries, width) catch return error.ChunkTooLarge;
            try batch.value_bytes.ensureTotalCapacity(allocator, len);
        },
    }
    if (batch.physical_type == .byte_array) batch.offsets.appendAssumeCapacity(0);
    if (batch.max_definition_level > 1 or batch.max_repetition_level > 0) {
        try batch.def_levels.ensureTotalCapacity(allocator, entries);
    }
    if (batch.max_repetition_level > 0) try batch.rep_levels.ensureTotalCapacity(allocator, entries);
}

/// Trims bitmap buffers to whole bytes covering the value slots.
fn finish(batch: *Batch) void {
    const bitmap_len = (batch.value_count + 7) / 8;
    if (batch.validity_bits.items.len > bitmap_len) batch.validity_bits.shrinkRetainingCapacity(bitmap_len);
    if (batch.physical_type == .boolean) {
        const value_bits = (batch.value_count + 7) / 8;
        if (batch.value_bytes.items.len > value_bits) batch.value_bytes.shrinkRetainingCapacity(value_bits);
    }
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

const PageDecoder = struct {
    allocator: std.mem.Allocator,
    scratch_allocator: std.mem.Allocator,
    scratch: *Scratch,
    chunk: Chunk,
    batch: *Batch,
    entries: usize,
    check_first_row: bool = true,

    fn dictionaryPage(d: *PageDecoder, header: page.Header, payload: []const u8) Error!void {
        const info = header.dictionary.?;
        if (info.encoding != .plain and info.encoding != .plain_dictionary) return error.UnsupportedEncoding;
        const body = try d.decompress(payload, header.uncompressed_size);
        const count: usize = info.num_values;
        const scratch = d.scratch;
        scratch.dict_values.clearRetainingCapacity();
        scratch.dict_ends.clearRetainingCapacity();
        switch (d.batch.physical_type) {
            .boolean => return error.UnsupportedEncoding,
            .byte_array => {
                if (count > body.len / 4) return error.CorruptPage;
                try scratch.dict_ends.resize(d.scratch_allocator, count);
                try decodeDictionaryByteArrays(d.scratch_allocator, body, scratch);
            },
            else => {
                const width = valueWidth(d.batch);
                const len = std.math.mul(usize, count, width) catch return error.CorruptPage;
                if (len > body.len) return error.CorruptPage;
                try scratch.dict_values.resize(d.scratch_allocator, len);
                @memcpy(scratch.dict_values.items, body[0..len]);
            },
        }
        scratch.dict_count = count;
    }

    fn dataPageV1(d: *PageDecoder, header: page.Header, payload: []const u8) Error!void {
        const info = header.data.?;
        const n: usize = info.num_values;
        if (n > d.entries - d.batch.len) return error.CorruptPage;
        const body = try d.decompress(payload, header.uncompressed_size);
        var pos: usize = 0;
        const column = d.chunk.column;
        if (column.max_repetition_level > 0) {
            const out = d.batch.rep_levels.addManyAsSliceAssumeCapacity(n);
            pos += try decodeLevelsV1(body, info.repetition_level_encoding, column.max_repetition_level, out);
            try d.countRows(out);
        } else d.batch.row_count += n;
        const counts = try d.definitionLevels(body[pos..], info.definition_level_encoding, n, &pos, true);
        try d.values(body[pos..], info.encoding, n, counts);
    }

    fn dataPageV2(d: *PageDecoder, header: page.Header, payload: []const u8) Error!void {
        const info = header.data_v2.?;
        const n: usize = info.num_values;
        if (n > d.entries - d.batch.len) return error.CorruptPage;
        const column = d.chunk.column;
        const rep_len: usize = info.repetition_levels_byte_length;
        const def_len: usize = info.definition_levels_byte_length;
        if (column.max_repetition_level > 0) {
            const out = d.batch.rep_levels.addManyAsSliceAssumeCapacity(n);
            var levels = try rle.Decoder.init(payload[0..rep_len], rle.bitWidth(column.max_repetition_level));
            try levels.decode(u16, out);
            try checkLevels(out, column.max_repetition_level);
            try d.countRows(out);
        } else d.batch.row_count += n;
        var unused: usize = 0;
        const counts = try d.definitionLevels(payload[rep_len..][0..def_len], .rle, n, &unused, false);
        const stored = payload[rep_len + def_len ..];
        const values_size = header.uncompressed_size - rep_len - def_len;
        // Some writers store a codec stream for an empty values section;
        // with nothing to decode, the codec is skipped.
        const body: []const u8 = if (values_size == 0)
            &.{}
        else if (info.is_compressed)
            try d.decompress(stored, values_size)
        else
            stored;
        try d.values(body, info.encoding, n, counts);
    }

    /// Counts the records that `rep` starts. The first entry of a chunk must
    /// start a record; Arrow C++ once skipped a value when it did not.
    fn countRows(d: *PageDecoder, rep: []const u16) Error!void {
        if (rep.len == 0) return;
        if (d.check_first_row and d.batch.rep_levels.items.len == rep.len and rep[0] != 0) return error.CorruptPage;
        var rows: usize = 0;
        for (rep) |level| rows += @intFromBool(level == 0);
        d.batch.row_count += rows;
    }

    /// Decodes `n` definition levels, records nulls and the validity of the
    /// page's value slots, and returns the present and slot counts.
    /// `prefixed` selects the v1 form, whose RLE data starts with a 4-byte
    /// length; `pos` advances past it.
    fn definitionLevels(d: *PageDecoder, src: []const u8, encoding: metadata.Encoding, n: usize, pos: *usize, prefixed: bool) Error!Counts {
        const batch = d.batch;
        const max_def = batch.max_definition_level;
        if (max_def == 0) return .{ .present = n, .slots = n };
        const keep = max_def > 1 or batch.max_repetition_level > 0;
        const spaced = batch.layout == .spaced;
        if (!keep and (encoding == .rle or !prefixed)) {
            const data = if (prefixed) try lengthPrefixed(src, pos) else src;
            var target: []u8 = undefined;
            var start: usize = 0;
            if (spaced) {
                try growBitmap(d.allocator, &batch.validity_bits, batch.value_count + n);
                target = batch.validity_bits.items;
                start = batch.value_count;
            } else {
                try d.scratch.bitmap.resize(d.scratch_allocator, n / 8 + 1);
                target = d.scratch.bitmap.items;
            }
            const present = try rle.decodeBitmap(data, n, target, start);
            return d.record(n, .{ .present = present, .slots = if (spaced) n else present });
        }
        const levels: []u16 = if (keep)
            batch.def_levels.addManyAsSliceAssumeCapacity(n)
        else blk: {
            try d.scratch.levels.resize(d.scratch_allocator, n);
            break :blk d.scratch.levels.items;
        };
        if (prefixed) {
            pos.* += try decodeLevelsV1(src, encoding, max_def, levels);
        } else {
            var decoder = try rle.Decoder.init(src, rle.bitWidth(max_def));
            try decoder.decode(u16, levels);
            try checkLevels(levels, max_def);
        }
        var present: usize = 0;
        for (levels) |level| present += @intFromBool(level == max_def);
        if (!spaced) return d.record(n, .{ .present = present, .slots = present });
        // A slot exists for every entry at or below the innermost repeated
        // node; a flat column's element level is 0, so every entry is one.
        const element_def = batch.element_definition_level;
        var slots: usize = 0;
        for (levels) |level| slots += @intFromBool(level >= element_def);
        try growBitmap(d.allocator, &batch.validity_bits, batch.value_count + slots);
        var slot = batch.value_count;
        for (levels) |level| {
            if (level < element_def) continue;
            bits.set(batch.validity_bits.items, slot, level == max_def);
            slot += 1;
        }
        return d.record(n, .{ .present = present, .slots = slots });
    }

    fn record(d: *PageDecoder, n: usize, counts: Counts) Counts {
        d.batch.null_count += n - counts.present;
        d.batch.null_slots += counts.slots - counts.present;
        return counts;
    }

    /// Decodes the present values of a page with `n` level entries into its
    /// value slots and advances the batch by `n` entries.
    fn values(d: *PageDecoder, src: []const u8, encoding: metadata.Encoding, n: usize, counts: Counts) Error!void {
        const batch = d.batch;
        const slot_base = batch.value_count;
        switch (batch.physical_type) {
            .boolean => try d.booleanValues(src, encoding, slot_base, counts.slots, counts.present),
            .byte_array => try d.byteArrayValues(src, encoding, slot_base, counts.slots, counts.present),
            else => try d.fixedValues(src, encoding, slot_base, counts.slots, counts.present),
        }
        batch.len += n;
        batch.value_count += counts.slots;
    }

    fn fixedValues(d: *PageDecoder, src: []const u8, encoding: metadata.Encoding, slot_base: usize, slots: usize, present: usize) Error!void {
        const batch = d.batch;
        const width = valueWidth(batch);
        std.debug.assert(batch.value_bytes.items.len == slot_base * width);
        const region = batch.value_bytes.addManyAsSliceAssumeCapacity(slots * width);
        const validity: ?BitRange = if (slots == present) null else d.pageValidity(slot_base, slots);
        switch (encoding) {
            .delta_byte_array => {
                if (batch.physical_type != .fixed_len_byte_array) return error.UnsupportedEncoding;
                var temporary: Batch = .{ .physical_type = .byte_array };
                defer temporary.deinit(d.allocator);
                try temporary.offsets.ensureTotalCapacity(d.allocator, present + 1);
                temporary.offsets.appendAssumeCapacity(0);
                var decoder = d.*;
                decoder.batch = &temporary;
                try decoder.byteArrayValues(src, encoding, 0, present, present);
                var dense: usize = 0;
                for (0..slots) |i| {
                    const dest = region[i * width ..][0..width];
                    if (validity == null or validity.?.get(i)) {
                        const start = temporary.offsets.items[dense];
                        const end = temporary.offsets.items[dense + 1];
                        if (end - start != width) return error.CorruptPage;
                        @memcpy(dest, temporary.bytes.items[start..end]);
                        dense += 1;
                    } else @memset(dest, 0);
                }
            },
            .delta_binary_packed => {
                switch (batch.physical_type) {
                    .int32 => _ = try delta.decode(i32, src, @as([*]i32, @ptrCast(@alignCast(region.ptr)))[0..present]),
                    .int64 => _ = try delta.decode(i64, src, @as([*]i64, @ptrCast(@alignCast(region.ptr)))[0..present]),
                    else => return error.UnsupportedEncoding,
                }
                if (validity) |valid| {
                    var dense = present;
                    var i = slots;
                    while (i > 0) {
                        i -= 1;
                        const dest = region[i * width ..][0..width];
                        if (valid.get(i)) {
                            dense -= 1;
                            std.mem.copyBackwards(u8, dest, region[dense * width ..][0..width]);
                        } else @memset(dest, 0);
                    }
                }
            },
            .byte_stream_split => {
                if (batch.physical_type == .int96) return error.UnsupportedEncoding;
                const length = std.math.mul(usize, present, width) catch return error.CorruptPage;
                if (src.len < length) return error.CorruptPage;
                var dense: usize = 0;
                for (0..slots) |i| {
                    const slot = region[i * width ..][0..width];
                    if (validity == null or validity.?.get(i)) {
                        for (slot, 0..) |*byte, lane| byte.* = src[lane * present + dense];
                        dense += 1;
                    } else @memset(slot, 0);
                }
            },
            .plain => {
                const len = std.math.mul(usize, present, width) catch return error.CorruptPage;
                if (len > src.len) return error.CorruptPage;
                scatterFixed(width, region, src[0..len], validity);
            },
            .plain_dictionary, .rle_dictionary => {
                if (d.scratch.dict_count == 0 and present > 0) return error.CorruptPage;
                try d.scratch.indices.resize(d.scratch_allocator, present);
                const indices = d.scratch.indices.items;
                try dictionary.decodeIndices(src, indices);
                try gatherFixed(width, region, d.scratch.dict_values.items, d.scratch.dict_count, indices, validity);
            },
            else => return error.UnsupportedEncoding,
        }
    }

    fn byteArrayValues(d: *PageDecoder, src: []const u8, encoding: metadata.Encoding, slot_base: usize, slots: usize, present: usize) Error!void {
        const batch = d.batch;
        std.debug.assert(batch.offsets.items.len == slot_base + 1);
        const ends = batch.offsets.addManyAsSliceAssumeCapacity(slots);
        const dense_ends = ends[0..present];
        switch (encoding) {
            .plain => _ = try plain.decodeByteArrays(d.allocator, src, dense_ends, &batch.bytes),
            .delta_length_byte_array, .delta_byte_array => {
                var position: usize = 0;
                if (encoding == .delta_byte_array) {
                    try d.scratch.indices.resize(d.scratch_allocator, present);
                    position = try delta.decode(i32, src, @as([*]i32, @ptrCast(d.scratch.indices.items.ptr))[0..present]);
                }
                position += try delta.decode(i32, src[position..], @as([*]i32, @ptrCast(dense_ends.ptr))[0..present]);
                var previous_start: usize = batch.bytes.items.len;
                var previous_len: usize = 0;
                for (dense_ends, 0..) |*end, i| {
                    const suffix = end.*;
                    const prefix = if (encoding == .delta_byte_array) d.scratch.indices.items[i] else 0;
                    if (suffix > std.math.maxInt(i32) or prefix > previous_len or suffix > src.len - position) return error.CorruptPage;
                    const length = std.math.add(usize, prefix, suffix) catch return error.CorruptPage;
                    const total = std.math.add(usize, batch.bytes.items.len, length) catch return error.CorruptPage;
                    if (total > std.math.maxInt(u32)) return error.CorruptPage;
                    try batch.bytes.ensureUnusedCapacity(d.allocator, length);
                    const start = batch.bytes.items.len;
                    batch.bytes.appendSliceAssumeCapacity(batch.bytes.items[previous_start..][0..prefix]);
                    batch.bytes.appendSliceAssumeCapacity(src[position..][0..suffix]);
                    position += suffix;
                    previous_start = start;
                    previous_len = length;
                    end.* = @intCast(total);
                }
            },
            .plain_dictionary, .rle_dictionary => {
                if (d.scratch.dict_count == 0 and present > 0) return error.CorruptPage;
                try d.scratch.indices.resize(d.scratch_allocator, present);
                const indices = d.scratch.indices.items;
                try dictionary.decodeIndices(src, indices);
                try dictionary.gatherByteArrays(d.allocator, d.scratch.dict_ends.items, d.scratch.dict_values.items, indices, dense_ends, &batch.bytes);
            },
            else => return error.UnsupportedEncoding,
        }
        if (slots != present) {
            const previous_end = batch.offsets.items[slot_base];
            expandEnds(ends, present, previous_end, d.pageValidity(slot_base, slots));
        }
    }

    fn booleanValues(d: *PageDecoder, src: []const u8, encoding: metadata.Encoding, slot_base: usize, slots: usize, present: usize) Error!void {
        const batch = d.batch;
        const bitmap_len = (slot_base + slots + 7) / 8;
        const old_len = batch.value_bytes.items.len;
        if (bitmap_len > old_len) {
            try batch.value_bytes.ensureTotalCapacity(d.allocator, bitmap_len);
            batch.value_bytes.appendNTimesAssumeCapacity(0, bitmap_len - old_len);
        }
        const values_bits = batch.value_bytes.items;
        switch (encoding) {
            .plain => {
                if (present > src.len * 8) return error.CorruptPage;
                bits.copy(values_bits, slot_base, src, 0, present);
            },
            .rle => {
                if (src.len < 4) return error.CorruptPage;
                const len = std.mem.readInt(u32, src[0..4], .little);
                if (len > src.len - 4) return error.CorruptPage;
                try d.scratch.indices.resize(d.scratch_allocator, present);
                var decoder = try rle.Decoder.init(src[4..][0..len], 1);
                try decoder.decode(u32, d.scratch.indices.items);
                for (d.scratch.indices.items, 0..) |value, i| bits.set(values_bits, slot_base + i, value & 1 == 1);
            },
            else => return error.UnsupportedEncoding,
        }
        if (slots != present) expandBits(values_bits, slot_base, slots, present, d.pageValidity(slot_base, slots));
    }

    /// Validity bits of the current page's entries, as a bit range.
    fn pageValidity(d: *PageDecoder, slot_base: usize, slots: usize) BitRange {
        return .{ .bits = d.batch.validity_bits.items, .start = slot_base, .len = slots };
    }

    fn decompress(d: *PageDecoder, payload: []const u8, uncompressed_size: usize) Error![]const u8 {
        if (d.chunk.codec == .uncompressed) return payload;
        if (!codec.isSupported(d.chunk.codec)) return error.UnsupportedCompression;
        try d.scratch.decompressed.resize(d.scratch_allocator, uncompressed_size);
        try codec.decompress(d.scratch_allocator, &d.scratch.codec, d.chunk.codec, payload, d.scratch.decompressed.items);
        return d.scratch.decompressed.items;
    }
};

const Counts = struct {
    /// Entries at the maximum definition level.
    present: usize,
    /// Value slots the page adds to the batch.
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

fn lowMask(len: usize) u64 {
    return if (len >= 64) std.math.maxInt(u64) else (@as(u64, 1) << @intCast(len)) - 1;
}

/// Grows `bitmap` with zero bytes to cover `len` bits.
fn growBitmap(allocator: std.mem.Allocator, bitmap: anytype, len: usize) Error!void {
    const bytes = (len + 7) / 8;
    if (bytes > bitmap.items.len) try bitmap.appendNTimes(allocator, 0, bytes - bitmap.items.len);
}

/// Returns the bytes after a 4-byte little-endian length prefix and
/// advances `pos` past them.
fn lengthPrefixed(src: []const u8, pos: *usize) Error![]const u8 {
    if (src.len < 4) return error.CorruptPage;
    const len = std.mem.readInt(u32, src[0..4], .little);
    if (len > src.len - 4) return error.CorruptPage;
    pos.* += 4 + @as(usize, len);
    return src[4..][0..len];
}

/// Copies dense values of `width` bytes to their slots in `region`. With
/// `validity`, a slot whose bit is clear becomes zero bytes.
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
            @memset(out[i..][0..take], [_]u8{0} ** width);
        } else {
            var w = word;
            for (out[i..][0..take]) |*slot| {
                if (w & 1 == 1) {
                    slot.* = in[k];
                    k += 1;
                } else {
                    slot.* = [_]u8{0} ** width;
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

/// Gathers dictionary entries of `width` bytes into the slots of `region`.
fn gatherFixed(width: usize, region: []u8, dict: []const u8, dict_count: usize, indices: []const u32, validity: ?BitRange) Error!void {
    var max: u32 = 0;
    for (indices) |index| max = @max(max, index);
    if (indices.len > 0 and max >= dict_count) return error.CorruptPage;
    switch (width) {
        4 => gatherWidth(4, region, dict, indices, validity),
        8 => gatherWidth(8, region, dict, indices, validity),
        12 => gatherWidth(12, region, dict, indices, validity),
        else => {
            var k: usize = 0;
            const slots = region.len / width;
            for (0..slots) |i| {
                const slot = region[i * width ..][0..width];
                const present = if (validity) |range| range.get(i) else true;
                if (present) {
                    @memcpy(slot, dict[indices[k] * width ..][0..width]);
                    k += 1;
                } else {
                    @memset(slot, 0);
                }
            }
        },
    }
}

/// Caller has checked that every index is inside `dict`.
fn gatherWidth(comptime width: usize, region: []u8, dict: []const u8, indices: []const u32, validity: ?BitRange) void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    const entries: [*]const Slot = @ptrCast(dict.ptr);
    const range = validity orelse {
        for (indices, out) |index, *slot| slot.* = entries[index];
        return;
    };
    var k: usize = 0;
    var i: usize = 0;
    while (i < out.len) {
        const take = @min(64, out.len - i);
        const mask = lowMask(take);
        const word = bits.load64(range.bits, range.start + i) & mask;
        if (word == mask) {
            for (out[i..][0..take], indices[k..][0..take]) |*slot, index| slot.* = entries[index];
            k += take;
        } else if (word == 0) {
            @memset(out[i..][0..take], [_]u8{0} ** width);
        } else {
            var w = word;
            for (out[i..][0..take]) |*slot| {
                if (w & 1 == 1) {
                    slot.* = entries[indices[k]];
                    k += 1;
                } else {
                    slot.* = [_]u8{0} ** width;
                }
                w >>= 1;
            }
        }
        i += take;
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

fn decodeLevelsV1(src: []const u8, encoding: metadata.Encoding, max_level: u16, out: []u16) Error!usize {
    const width = rle.bitWidth(max_level);
    const used = switch (encoding) {
        .rle => blk: {
            if (src.len < 4) return error.CorruptPage;
            const len = std.mem.readInt(u32, src[0..4], .little);
            if (len > src.len - 4) return error.CorruptPage;
            var decoder = try rle.Decoder.init(src[4..][0..len], width);
            try decoder.decode(u16, out);
            break :blk 4 + @as(usize, len);
        },
        .bit_packed => try rle.decodeBitPackedMsb(u16, src, width, out),
        else => return error.UnsupportedEncoding,
    };
    try checkLevels(out, max_level);
    return used;
}

fn checkLevels(levels: []const u16, max_level: u16) Error!void {
    for (levels) |level| {
        if (level > max_level) return error.CorruptPage;
    }
}

fn decodeDictionaryByteArrays(allocator: std.mem.Allocator, body: []const u8, scratch: *Scratch) Error!void {
    const ends = scratch.dict_ends.items;
    try scratch.dict_values.ensureTotalCapacity(allocator, body.len);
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
    }, .dense, .{}, &batch));
}

test "[property] - [Boolean expansion]: preserves nullable values, tails, and surrounding bits" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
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
            const valid = bits.get(&validity, start + i);
            const value = valid and random.boolean();
            bits.set(&expected, base + i, value);
            if (valid) {
                bits.set(&output, base + present, value);
                present += 1;
            }
        }
        expandBits(&output, base, slots, present, .{ .bits = &validity, .start = start, .len = slots });
        try std.testing.expectEqualSlices(u8, &expected, &output);
    }
}
