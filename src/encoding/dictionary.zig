//! Dictionary-encoded data pages: a one-byte bit width followed by RLE/bit-packed
//! hybrid indices into the chunk's dictionary page. This file gathers byte-array
//! values through the indices and writes indices; fixed-width gathers are among
//! the decoder's kernels. An index at or past the end of the dictionary returns
//! `error.CorruptPage`.

const std = @import("std");

const bits = @import("../bits.zig");
const plain = @import("plain.zig");
const rle = @import("../rle.zig");
const short_key = @import("../short_key.zig");

pub const Error = error{ CorruptPage, OutOfMemory };

/// Largest index in `values`, reduced eight lanes at a time.
pub fn maxIndex(values: []const u32) u32 {
    const Lanes = @Vector(8, u32);
    var lanes: Lanes = @splat(0);
    var i: usize = 0;
    while (i + 8 <= values.len) : (i += 8) {
        const chunk: Lanes = values[i..][0..8].*;
        lanes = @max(lanes, chunk);
    }
    var max = @reduce(.Max, lanes);
    for (values[i..]) |value| max = @max(max, value);
    return max;
}

/// Indices decoded per call of the index decoder by `gatherByteArrays`.
pub const index_block = 1024;

/// Where a dictionary entry's bytes are: an offset into the dictionary's bytes,
/// and its length.
const Span = struct { from: u32, len: u32 };

/// Bytes read from an entry's start by the windowed copy of `gatherByteArrays`.
/// An entry of at most this length is copied whole; the bytes past its end
/// are overwritten by the next entry or left in the spare capacity.
pub const copy_window = 32;

/// Copies each span's entry into `region` as a `window`-byte move, which
/// writes past the entry's end into the next value's place, and writes the
/// end offsets from `start`. Each entry is at most `window` bytes long.
fn copyWindows(comptime window: usize, region: []u8, dictionary_bytes: []const u8, spans: []const Span, ends: []u32, start: usize) void {
    var written: usize = 0;
    for (spans, ends) |span, *end| {
        region[written..][0..window].* = dictionary_bytes[span.from..][0..window].*;
        written += span.len;
        end.* = @intCast(start + written);
    }
}

/// Gathers `ends.len` byte arrays from a dictionary stored as end offsets plus
/// bytes, taking their indices from `decoder` one block at a time. Each block
/// locates its entries once, sizes its reservation from their lengths, then
/// copies them. Appends the values to `bytes` and writes their end offsets to
/// `ends`.
///
/// A block whose entries are all at most `copy_window` bytes, and whose window
/// reads stay inside `dictionary_bytes`, copies each entry as one fixed
/// window, so no entry takes a length-dependent path. `dictionary_bytes` may
/// hold capacity past its last entry for those reads: the caller passes the
/// dictionary's allocated slice, at least `copy_window` bytes longer than its entries.
pub fn gatherByteArrays(
    allocator: std.mem.Allocator,
    dictionary_ends: []const u32,
    dictionary_bytes: []const u8,
    decoder: *rle.Decoder,
    ends: []u32,
    bytes: *std.ArrayList(u8),
) Error!void {
    var indices: [index_block]u32 = undefined;
    var spans: [index_block]Span = undefined;
    var done: usize = 0;
    while (done < ends.len) {
        const n = @min(index_block, ends.len - done);
        const block = indices[0..n];
        try decoder.decode(u32, block);
        // One comparison of the block's largest index replaces a check per value.
        if (maxIndex(block) >= dictionary_ends.len) return error.CorruptPage;
        var total: usize = 0;
        var longest: u32 = 0;
        var last_from: u32 = 0;
        const last_end = dictionary_ends.len - 1;
        for (block, spans[0..n]) |index, *span| {
            // Index 0 starts at 0: its predecessor is read at a clamped index and masked, so no branch depends on the index.
            const from = dictionary_ends[@min(index -% 1, last_end)] * @intFromBool(index != 0);
            span.* = .{ .from = from, .len = dictionary_ends[index] - from };
            total += span.len;
            longest = @max(longest, span.len);
            last_from = @max(last_from, from);
        }
        const start = bytes.items.len;
        if (total > std.math.maxInt(u32) - start) return error.CorruptPage;
        if (longest <= copy_window and @as(usize, last_from) + copy_window <= dictionary_bytes.len) {
            try bytes.ensureUnusedCapacity(allocator, total + copy_window);
            const region = bytes.addManyAsSliceAssumeCapacity(total + copy_window);
            const ends_block = ends[done..][0..n];
            // The narrowest window that holds the block's longest entry, so short
            // values write few bytes beyond their own.
            if (longest <= 8) {
                copyWindows(8, region, dictionary_bytes, spans[0..n], ends_block, start);
            } else if (longest <= 16) {
                copyWindows(16, region, dictionary_bytes, spans[0..n], ends_block, start);
            } else {
                copyWindows(copy_window, region, dictionary_bytes, spans[0..n], ends_block, start);
            }
            bytes.shrinkRetainingCapacity(start + total);
        } else {
            try bytes.ensureUnusedCapacity(allocator, total);
            const region = bytes.addManyAsSliceAssumeCapacity(total);
            var written: usize = 0;
            for (spans[0..n], ends[done..][0..n]) |span, *end| {
                plain.copyBytes(region[written..][0..span.len], dictionary_bytes[span.from..][0..span.len]);
                written += span.len;
                end.* = @intCast(start + written);
            }
        }
        done += n;
    }
}

/// What one page shows of a chunk's dictionary: whether the chunk is smaller with it.
pub const Trial = struct {
    /// The values of the page, and those of them that are new to the dictionary, in the first
    /// half of the page and in the second.
    values: usize,
    new: [2]usize,
    /// The bytes that the page takes in the file without the dictionary and with it, and
    /// those that its new values take in the dictionary.
    plain: usize,
    indices: usize,
    added: usize,

    /// The bytes of the next `ahead` values with the dictionary, as a part of those without:
    /// over 1 when it does not pay. The values to come are like those of the page, but new ones
    /// become rarer from page to page, as they do from half to half of this one. If no page
    /// before has used the dictionary, this one could do without, so its bytes count too.
    pub fn share(trial: Trial, ahead: usize, first: bool) f64 {
        const pages = real(ahead) / real(trial.values);
        const by_half = if (trial.new[1] >= trial.new[0]) 1 else real(trial.new[1]) / real(trial.new[0]);
        // The new values of the pages to come, a page in which all are as new as in the second
        // half of this one being 1: factor, factor², and so on.
        const factor = by_half * by_half;
        const sum = if (factor == 1) pages else factor * (1 - std.math.pow(f64, factor, pages)) / (1 - factor);
        const new = trial.new[0] + trial.new[1];
        const added = if (new == 0) 0 else real(trial.added) * 2 * real(trial.new[1]) / real(new) * sum;
        const counted = pages + @as(f64, if (first) 1 else 0);
        const with = counted * real(trial.indices) + added + if (first) real(trial.added) else 0;
        return with / @max(1, counted * real(trial.plain));
    }

    fn real(count: usize) f64 {
        return @floatFromInt(count);
    }
};

test "[unit] - [dictionary trial]: a dictionary pays when few of the values to come are new" {
    // A page of 8,192 INT64 values that are all new: more of them cost their index on top.
    const distinct: Trial = .{ .values = 8192, .new = .{ 4096, 4096 }, .plain = 65_536, .indices = 13_315, .added = 65_536 };
    for ([_]usize{ 0, 8192, 1 << 20 }) |ahead| try std.testing.expect(distinct.share(ahead, true) > 1.2);
    // Drawn from 20,000 values: the first page alone is larger with a dictionary, the chunk is not.
    const drawn: Trial = .{ .values = 8192, .new = .{ 3704, 3018 }, .plain = 65_536, .indices = 13_315, .added = 53_776 };
    try std.testing.expect(drawn.share(0, true) > 1);
    try std.testing.expect(drawn.share(1 << 17, true) < 0.4);
    // No value of a later page is new, or each is.
    const known: Trial = .{ .values = 8192, .new = .{ 0, 0 }, .plain = 65_536, .indices = 14_339, .added = 0 };
    try std.testing.expect(known.share(1 << 17, false) < 0.22);
    try std.testing.expect(distinct.share(1 << 17, false) > 1.2);
    // Values that compress better than their indices need no dictionary, however few they are.
    const alike: Trial = .{ .values = 8192, .new = .{ 1, 0 }, .plain = 60, .indices = 100, .added = 10 };
    try std.testing.expect(alike.share(1 << 17, true) > 1.6);
}

/// Failures of `Builder`: memory, or a value or dictionary that the
/// format cannot describe.
pub const BuildError = std.mem.Allocator.Error || error{PageTooLarge};

/// Builds a chunk's dictionary while the writer encodes values. Entries are
/// the distinct values in first-use order, and `plain` holds the dictionary
/// page's PLAIN bytes. Values are equal when their bytes are equal, so two
/// floats with different bit patterns (including -0.0 and +0.0) are distinct.
pub const Builder = struct {
    /// Dictionary page bytes: a byte-array entry is its 4-byte length and its
    /// bytes; a fixed-width entry is its bytes.
    plain: std.ArrayList(u8) = .empty,
    /// One for each value that is not short (see `isShort`).
    entries: std.ArrayList(Entry) = .empty,
    /// Number of distinct values.
    count: usize = 0,
    /// Open-addressing table of the values. Its length is zero or a power of two. A slot is
    /// zero when it is empty. Otherwise its low bits, as many as number the slots, hold a
    /// value's index plus one, and those above them a part of the value's hash that did not
    /// choose the slot. So a table stays small, and a lookup seldom compares with another
    /// value than its own. `slots` is the front of `table`, whose rest an earlier, larger
    /// dictionary left.
    slots: []u32 = &.{},
    table: []u32 = &.{},
    /// Number of the page whose values are being added, from 1.
    page: u32 = 1,
    /// The values that earlier pages added, and their bytes in `plain`.
    earlier: struct { count: usize = 0, bytes: usize = 0 } = .{},
    byte_array: bool = true,
    width: usize = 0,

    /// Values that a call of `find` takes.
    pub const block = 32;
    /// The widest value of a fixed width that is short.
    pub const short_width = 8;

    /// A value that is not short. `key` stands for one of at most `short_key.width` bytes
    /// whole; a longer one has its hash there, and its bytes, which begin at `start`, are
    /// compared in `plain`. `page` is the last page that held the value.
    const Entry = struct { key: u128, len: u32, start: u32, page: u32 };

    pub const Found = struct {
        index: u32,
        /// The value was added before since the last `newPage`.
        on_page: bool,
    };

    pub fn deinit(b: *Builder, allocator: std.mem.Allocator) void {
        b.plain.deinit(allocator);
        b.entries.deinit(allocator);
        allocator.free(b.table);
        b.* = undefined;
    }

    /// Empties the dictionary for values of one kind, keeping its capacity.
    /// A fixed-width kind takes `width` bytes per value.
    pub fn reset(b: *Builder, byte_array: bool, width: usize) void {
        b.plain.clearRetainingCapacity();
        b.entries.clearRetainingCapacity();
        b.count = 0;
        // The next value starts a small table, so a column pays for its own values only.
        b.slots = b.table[0..0];
        b.page = 1;
        b.earlier = .{};
        b.byte_array = byte_array;
        b.width = width;
    }

    /// Whether the values have a fixed width of at most `short_width` bytes. Those are added
    /// in runs with `addShort`, and others with `find`.
    pub fn isShort(b: *const Builder) bool {
        return !b.byte_array and b.width <= short_width;
    }

    /// Starts a page: no value has been added on it.
    pub fn newPage(b: *Builder) void {
        b.earlier = .{ .count = b.count, .bytes = b.plain.items.len };
        b.page +%= 1;
        if (b.page != 0) return;
        for (b.entries.items) |*entry| entry.page = 0;
        b.page = 1;
    }

    /// Number of distinct values.
    pub fn len(b: *const Builder) usize {
        return b.count;
    }

    /// Bytes of memory that the dictionary holds.
    pub fn heldBytes(b: *const Builder) usize {
        return b.plain.capacity + b.entries.capacity * @sizeOf(Entry) + b.table.len * @sizeOf(u32);
    }

    /// The PLAIN bytes of byte array number `index`: its length and its bytes.
    pub fn plainOf(b: *const Builder, index: u32) []const u8 {
        const entry = b.entries.items[index];
        return b.plain.items[entry.start - 4 ..][0 .. 4 + entry.len];
    }

    /// Bytes of the dictionary page, which the writer bounds.
    pub fn bytes(b: *const Builder) usize {
        return b.plain.items.len;
    }

    /// Writes the index of each short value of `values`, which follow each other, to
    /// `indices`, adding the values that are new. A failed call leaves a part of them added.
    pub fn addShort(b: *Builder, allocator: std.mem.Allocator, values: []const u8, indices: []u32) BuildError!void {
        std.debug.assert(b.isShort() and b.width > 0 and values.len == indices.len * b.width);
        return switch (b.width) {
            4 => b.addWords(u32, true, allocator, values, indices),
            8 => b.addWords(u64, true, allocator, values, indices),
            1...3 => b.addWords(u32, false, allocator, values, indices),
            else => b.addWords(u64, false, allocator, values, indices),
        };
    }

    /// `addShort` for values that a `Word` holds, or with `fills` for those that fill it.
    fn addWords(b: *Builder, comptime Word: type, comptime fills: bool, allocator: std.mem.Allocator, values: []const u8, indices: []u32) BuildError!void {
        const width = if (fills) @sizeOf(Word) else b.width;
        var at: usize = 0;
        while (at < indices.len) {
            const found = indices[at..@min(at + block, indices.len)];
            try b.reserve(allocator, found.len);
            // A word is written and read whole, so the last one passes its value's end.
            try b.plain.ensureUnusedCapacity(allocator, found.len * width + @sizeOf(Word));
            const stored = b.plain.allocatedSlice();
            const table: Table = .of(b.slots);
            var hashes: [block]u64 = undefined;
            // Sorted columns, and those of few values, have many blocks of one value.
            const alike = fills and found.len == block and isOneWord(Word, values[at * width ..][0 .. block * @sizeOf(Word)]);
            const looked_up = found[0..if (alike) 1 else found.len];
            for (hashes[0..looked_up.len], at..) |*hash, i| hash.* = hashOfWord(loadWord(Word, fills, values, i * width, width));
            if (table.isFar()) {
                for (hashes[0..looked_up.len]) |hash| @prefetch(&table.slots[table.first(hash)], .{});
                // The value that a slot most likely stands for is compared with, so it is asked
                // for as well.
                for (hashes[0..looked_up.len]) |hash| @prefetch(stored.ptr + ((table.slots[table.first(hash)] & table.low) -| 1) * width, .{});
            }
            for (hashes[0..looked_up.len], looked_up, at..) |hash, *result, i| {
                const word = loadWord(Word, fills, values, i * width, width);
                const tag = table.tag(hash);
                var slot = table.first(hash);
                while (true) : (slot = table.next(slot)) {
                    const held = table.slots[slot];
                    // The index plus one, unless the slot is empty or of another hash.
                    const entry = held ^ tag;
                    if (entry <= table.low and entry != 0) {
                        if (wordAt(Word, stored, entry - 1, width) == word) {
                            result.* = entry - 1;
                            break;
                        }
                    } else if (held == 0) {
                        std.mem.writeInt(Word, stored[b.plain.items.len..][0..@sizeOf(Word)], word, .little);
                        b.plain.items.len += width;
                        b.count += 1;
                        table.slots[slot] = tag | @as(u32, @intCast(b.count));
                        result.* = @intCast(b.count - 1);
                        break;
                    }
                }
            }
            if (alike) found[0..block].* = @splat(found[0]);
            at += found.len;
        }
    }

    /// Whether the words of a block are all the same.
    fn isOneWord(comptime Word: type, raw: *const [block * @sizeOf(Word)]u8) bool {
        const words = bits.loadAs(@Vector(block, Word), raw);
        return @reduce(.And, words == @as(@Vector(block, Word), @splat(words[0])));
    }

    /// The short value at `at` in `values`.
    inline fn loadWord(comptime Word: type, comptime fills: bool, values: []const u8, at: usize, width: usize) Word {
        return if (fills) std.mem.readInt(Word, values[at..][0..@sizeOf(Word)], .little) else @truncate(bits.loadBytes(values, at, width));
    }

    /// Short value number `number` of `stored`, which goes on for a word past its last value.
    fn wordAt(comptime Word: type, stored: []const u8, number: usize, width: usize) Word {
        const unused: std.math.Log2Int(Word) = @intCast(8 * (@sizeOf(Word) - width));
        return std.mem.readInt(Word, stored[number * width ..][0..@sizeOf(Word)], .little) << unused >> unused;
    }

    /// Finds the index of each of up to `block` values that are not short, adding the values
    /// that are new, and whether the page held it already. A failed call leaves a part of
    /// them added.
    pub fn find(b: *Builder, allocator: std.mem.Allocator, values: []const []const u8, found: []Found) BuildError!void {
        std.debug.assert(!b.isShort() and values.len <= block and values.len == found.len);
        if (values.len == 0) return;
        try b.reserve(allocator, values.len);
        try b.entries.ensureUnusedCapacity(allocator, values.len);
        const table: Table = .of(b.slots);
        var keys: [block]u128 = undefined;
        var hashes: [block]u64 = undefined;
        for (values, keys[0..values.len], hashes[0..values.len]) |value, *key, *hash| {
            std.debug.assert(b.byte_array or value.len == b.width);
            if (value.len > std.math.maxInt(i32)) return error.PageTooLarge;
            key.* = keyOf(value);
            hash.* = hashOfKey(key.*, value.len);
            if (table.isFar()) @prefetch(&table.slots[table.first(hash.*)], .{});
        }
        const alike = values[0].len <= short_key.width and for (values[1..], keys[1..values.len]) |value, key| {
            if (key != keys[0] or value.len != values[0].len) break false;
        } else true;
        const looked_up = if (alike) 1 else values.len;
        for (values[0..looked_up], keys[0..looked_up], hashes[0..looked_up], found[0..looked_up]) |value, key, hash, *result| {
            const tag = table.tag(hash);
            var slot = table.first(hash);
            while (true) : (slot = table.next(slot)) {
                const held = table.slots[slot];
                const number = held ^ tag;
                if (number <= table.low and number != 0) {
                    const entry = &b.entries.items[number - 1];
                    if (entry.key != key or entry.len != value.len or (value.len > short_key.width and !std.mem.eql(u8, b.plain.items[entry.start..][0..value.len], value))) continue;
                    result.* = .{ .index = number - 1, .on_page = entry.page == b.page };
                    entry.page = b.page;
                    break;
                }
                if (held != 0) continue;
                const start = try b.append(allocator, value);
                b.entries.appendAssumeCapacity(.{ .key = key, .len = @intCast(value.len), .start = start, .page = b.page });
                b.count += 1;
                table.slots[slot] = tag | @as(u32, @intCast(b.count));
                result.* = .{ .index = @intCast(b.count - 1), .on_page = false };
                break;
            }
        }
        if (alike) @memset(found[1..], .{ .index = found[0].index, .on_page = true });
    }

    /// Adds `value` to the dictionary page and returns where its bytes begin.
    fn append(b: *Builder, allocator: std.mem.Allocator, value: []const u8) BuildError!u32 {
        const prefix: usize = if (b.byte_array) 4 else 0;
        const start = std.math.cast(u32, b.plain.items.len + prefix) orelse return error.PageTooLarge;
        try b.plain.ensureUnusedCapacity(allocator, prefix + value.len);
        const dst = b.plain.addManyAsSliceAssumeCapacity(prefix + value.len);
        if (b.byte_array) std.mem.writeInt(u32, dst[0..4], @intCast(value.len), .little);
        plain.copyBytes(dst[prefix..], value);
        return start;
    }

    /// The key of a value: a short one whole, and of a longer one its hash.
    fn keyOf(value: []const u8) u128 {
        return if (value.len <= short_key.width) short_key.of(value) else std.hash.Wyhash.hash(0, value);
    }

    /// The hash of a value from its key: the two halves multiplied, each mixed
    /// with a constant first, and the halves of the product folded together.
    fn hashOfKey(key: u128, length: usize) u64 {
        const high = @as(u64, @truncate(key >> 64)) ^ 0xa0761d6478bd642f;
        const low = @as(u64, @truncate(key)) ^ 0xe7037ed1a0b428db ^ length;
        const product = @as(u128, high) * low;
        return @as(u64, @truncate(product)) ^ @as(u64, @truncate(product >> 64));
    }

    /// The hash of a short value, whose highest bits depend on all bits of the value.
    fn hashOfWord(word: u64) u64 {
        return (word ^ word >> 32) *% 0x9e3779b97f4a7c15;
    }

    /// The slots, and how a hash is used with as many of them.
    const Table = struct {
        slots: []u32,
        /// The bits of a slot that hold an index plus one.
        low: u32,
        /// The bits of a hash below those that choose the first slot.
        shift: u6,

        inline fn of(slots: []u32) Table {
            return .{ .slots = slots, .low = @intCast(slots.len - 1), .shift = @intCast(64 - @as(u7, @ctz(slots.len))) };
        }

        inline fn first(table: Table, hash: u64) usize {
            return @intCast(hash >> table.shift);
        }

        inline fn next(table: Table, slot: usize) usize {
            return (slot + 1) & (table.slots.len - 1);
        }

        inline fn tag(table: Table, hash: u64) u32 {
            return @as(u32, @truncate(hash >> 8)) & ~table.low;
        }

        /// Whether the table is so large that many lookups miss the cache. The slots of a block
        /// are then asked for before the first of them is read.
        inline fn isFar(table: Table) bool {
            return table.slots.len * @sizeOf(u32) >= 64 * 1024;
        }
    };

    /// Whether a table of `slots` slots takes `count` values. At most half of a small one is
    /// used, and five eighths of a large one, whose size counts for more than a few steps.
    fn holds(slots: usize, count: usize) bool {
        return count <= slots / 2 or (slots >= 1 << 16 and count <= slots / 8 * 5);
    }

    /// Gives the table room for `more` values.
    fn reserve(b: *Builder, allocator: std.mem.Allocator, more: usize) BuildError!void {
        const count = b.count + more;
        if (holds(b.slots.len, count)) return;
        if (count > std.math.maxInt(i32) / 2) return error.PageTooLarge;
        var size = @max(256, std.math.ceilPowerOfTwoAssert(usize, count));
        while (!holds(size, count)) size *= 2;
        if (b.table.len < size) b.table = allocator.remap(b.table, size) orelse blk: {
            // What it held is found again below, so the old table makes room for the new one.
            allocator.free(b.table);
            b.table = &.{};
            b.slots = &.{};
            break :blk try allocator.alloc(u32, size);
        };
        b.slots = b.table[0..size];
        bits.fillBytes(std.mem.sliceAsBytes(b.slots), 0);
        const table: Table = .of(b.slots);
        if (b.isShort()) {
            for (0..b.count) |i| place(table, hashOfWord(bits.loadBytes(b.plain.items, i * b.width, b.width)), i + 1);
        } else for (b.entries.items, 1..) |entry, number| place(table, hashOfKey(entry.key, entry.len), number);
    }

    /// Puts value number `number`, counted from 1, in the first empty slot for its hash.
    fn place(table: Table, hash: u64, number: usize) void {
        var slot = table.first(hash);
        while (table.slots[slot] != 0) slot = table.next(slot);
        table.slots[slot] = table.tag(hash) | @as(u32, @intCast(number));
    }
};

/// Writes a dictionary-encoded page's values: one byte of bit width, then the
/// RLE/bit-packed hybrid of the indices. The width is the one that `entries`
/// distinct values need, so every index fits. `entries` is at least one.
pub fn encodeIndices(out: *std.Io.Writer, indices: []const u32, entries: usize) std.Io.Writer.Error!void {
    std.debug.assert(entries > 0);
    const width = rle.bitWidth(entries - 1);
    try out.writeByte(width);
    try rle.encodeHybrid(u32, out, indices, width);
}

/// The index of one value, which the dictionary gets when it is new.
fn indexOf(b: *Builder, value: []const u8) !u32 {
    if (b.isShort()) {
        var index: [1]u32 = undefined;
        try b.addShort(std.testing.allocator, value, &index);
        return index[0];
    }
    var found: [1]Builder.Found = undefined;
    try b.find(std.testing.allocator, &.{value}, &found);
    return found[0].index;
}

test "[unit] - [dictionary encoder]: entries follow first use and repeats share an index" {
    var b: Builder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(true, 0);
    try std.testing.expectEqual(@as(u32, 0), try indexOf(&b, "ab"));
    try std.testing.expectEqual(@as(u32, 1), try indexOf(&b, ""));
    try std.testing.expectEqual(@as(u32, 0), try indexOf(&b, "ab"));
    try std.testing.expectEqual(@as(u32, 2), try indexOf(&b, "cde"));
    try std.testing.expectEqual(@as(usize, 3), b.len());
    // Each entry is its length as four little-endian bytes, then its bytes.
    try std.testing.expectEqualSlices(u8, &.{ 2, 0, 0, 0, 'a', 'b', 0, 0, 0, 0, 3, 0, 0, 0, 'c', 'd', 'e' }, b.plain.items);
}

/// Adds `values`, `width` bytes each or of any length when it is null, to a dictionary, some of
/// them in runs or blocks and some alone, and checks each index against a map of the values.
fn expectFirstUse(b: *Builder, random: std.Random, width: ?usize, values: []const []const u8) !void {
    const gpa = std.testing.allocator;
    var seen: std.StringHashMapUnmanaged(u32) = .empty;
    defer seen.deinit(gpa);
    var page: std.StringHashMapUnmanaged(void) = .empty;
    defer page.deinit(gpa);
    var expected: std.ArrayList(u8) = .empty;
    defer expected.deinit(gpa);
    b.reset(width == null, width orelse 0);
    var at: usize = 0;
    while (at < values.len) {
        const wanted = if (random.boolean()) Builder.block else random.uintAtMost(usize, Builder.block);
        const part = values[at..][0..@min(values.len - at, wanted)];
        at += part.len;
        var indices: [Builder.block]u32 = undefined;
        var found: [Builder.block]Builder.Found = undefined;
        if (b.isShort()) {
            var run: std.ArrayList(u8) = .empty;
            defer run.deinit(gpa);
            for (part) |value| try run.appendSlice(gpa, value);
            try b.addShort(gpa, run.items, indices[0..part.len]);
        } else {
            try b.find(gpa, part, found[0..part.len]);
            for (part, found[0..part.len], indices[0..part.len]) |value, one, *index| {
                try std.testing.expectEqual(page.contains(value), one.on_page);
                try page.put(gpa, value, {});
                index.* = one.index;
            }
        }
        for (part, indices[0..part.len]) |value, index| {
            const entry = try seen.getOrPut(gpa, value);
            if (!entry.found_existing) {
                entry.value_ptr.* = seen.count() - 1;
                if (width == null) try expected.appendSlice(gpa, &std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(value.len))));
                try expected.appendSlice(gpa, value);
            }
            try std.testing.expectEqual(entry.value_ptr.*, index);
        }
        if (random.uintLessThan(u8, 6) > 0) continue;
        b.newPage();
        page.clearRetainingCapacity();
    }
    try std.testing.expectEqual(@as(usize, seen.count()), b.len());
    try std.testing.expectEqualSlices(u8, expected.items, b.plain.items);
}

test "[property] - [dictionary encoder]: values of every width get their index of first use" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var b: Builder = .{};
    defer b.deinit(gpa);
    // Every value begins somewhere in a pool, so values share leading and trailing bytes, and
    // values of one byte or none repeat often.
    var pool: [600]u8 = undefined;
    random.bytes(&pool);
    var values: [900][]const u8 = undefined;
    for ([_]?usize{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 16, 17, 40, null }) |width| {
        for (&values, 0..) |*value, i| {
            const length = width orelse random.uintAtMost(usize, 40);
            // Most of them lie in runs, so that a block may hold one value alone.
            value.* = if (i % 200 > 80) values[i - 1] else pool[random.uintAtMost(usize, pool.len - length)..][0..length];
        }
        try expectFirstUse(&b, random, width, &values);
    }
}

test "[property] - [dictionary encoder]: short values that share a half stay apart in a large table" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var b: Builder = .{};
    defer b.deinit(gpa);
    inline for (.{ u32, u64 }) |Word| {
        b.reset(false, @sizeOf(Word));
        // Values that share their low or their high half, each added twice.
        var values: [5000]Word = undefined;
        for (&values, 0..) |*value, i| value.* = if (i % 2 == 0) @intCast(i) else @as(Word, @intCast(i)) << (@bitSizeOf(Word) / 2) | 1;
        random.shuffle(Word, &values);
        var first: [values.len]u32 = undefined;
        var again: [values.len]u32 = undefined;
        try b.addShort(gpa, std.mem.sliceAsBytes(&values), &first);
        try b.addShort(gpa, std.mem.sliceAsBytes(&values), &again);
        for (first, again, 0..) |one, two, i| {
            try std.testing.expectEqual(@as(u32, @intCast(i)), one);
            try std.testing.expectEqual(one, two);
        }
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&values), b.plain.items);
    }
}

test "[edge] - [dictionary encoder]: a large table fills to five eighths before it doubles" {
    const gpa = std.testing.allocator;
    var b: Builder = .{};
    defer b.deinit(gpa);
    b.reset(false, 4);
    const values = try gpa.alloc(u32, 41_000);
    defer gpa.free(values);
    for (values, 0..) |*value, i| value.* = @intCast(i * 7);
    const indices = try gpa.alloc(u32, values.len);
    defer gpa.free(indices);
    const most = 65_536 / 8 * 5;
    try b.addShort(gpa, std.mem.sliceAsBytes(values[0..most]), indices[0..most]);
    try std.testing.expectEqual(@as(usize, 65_536), b.slots.len);
    try b.addShort(gpa, std.mem.sliceAsBytes(values[most..]), indices[most..]);
    try std.testing.expectEqual(@as(usize, 131_072), b.slots.len);
    for (0..2) |_| {
        for (indices, 0..) |index, i| try std.testing.expectEqual(@as(u32, @intCast(i)), index);
        try b.addShort(gpa, std.mem.sliceAsBytes(values), indices);
    }
}

test "[edge] - [dictionary encoder]: different values with one tag or one hash get their own index" {
    const gpa = std.testing.allocator;
    var b: Builder = .{};
    defer b.deinit(gpa);
    // The hash of a word can be run backwards: a chosen product times the inverse of the
    // factor, and then the same shift and exclusive or again. Its last eight bits choose no
    // slot and are in no tag.
    const factor: u64 = 0x9e3779b97f4a7c15;
    var inverse: u64 = factor;
    for (0..5) |_| inverse *%= 2 -% factor *% inverse;
    var words: [100]u64 = undefined;
    for (&words, 0..) |*word, i| {
        const mixed = (0x12345678_9abcde << 8 | @as(u64, i)) *% inverse;
        word.* = mixed ^ mixed >> 32;
        try std.testing.expectEqual(@as(u64, 0x12345678_9abcde), Builder.hashOfWord(word.*) >> 8);
    }
    b.reset(false, 8);
    for (0..2) |_| {
        var indices: [words.len]u32 = undefined;
        try b.addShort(gpa, std.mem.sliceAsBytes(&words), &indices);
        for (indices, 0..) |index, i| try std.testing.expectEqual(@as(u32, @intCast(i)), index);
    }

    // Wyhash multiplies the first eight bytes, less a constant, by the next eight. When the
    // first are that constant, the next do not change the hash.
    var one: [32]u8 = @splat('a');
    std.mem.writeInt(u64, one[0..8], 0xe7037ed1a0b428db, .little);
    var two = one;
    two[8] = 'b';
    try std.testing.expectEqual(Builder.keyOf(&one), Builder.keyOf(&two));
    b.reset(true, 0);
    for (0..2) |_| {
        try std.testing.expectEqual(@as(u32, 0), try indexOf(&b, &one));
        try std.testing.expectEqual(@as(u32, 1), try indexOf(&b, &two));
    }
}

test "[unit] - [dictionary encoder]: the table grows and every value keeps its index" {
    var b: Builder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(true, 0);
    for (0..2000) |i| {
        var text: [16]u8 = undefined;
        const value = try std.fmt.bufPrint(&text, "value-{d}", .{i});
        try std.testing.expectEqual(@as(u32, @intCast(i)), try indexOf(&b, value));
    }
    for (0..2000) |i| {
        var text: [16]u8 = undefined;
        const value = try std.fmt.bufPrint(&text, "value-{d}", .{i});
        try std.testing.expectEqual(@as(u32, @intCast(i)), try indexOf(&b, value));
    }
    try std.testing.expectEqual(@as(usize, 2000), b.len());
}

test "[edge] - [dictionary encoder]: pages are told apart after their number wraps" {
    var b: Builder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(true, 0);
    // An entry of page 1, and one of the last page that a number is left for.
    _ = try indexOf(&b, "first");
    b.page = std.math.maxInt(u32);
    _ = try indexOf(&b, "last");
    b.newPage();
    var found: [3]Builder.Found = undefined;
    try b.find(std.testing.allocator, &.{ "first", "last", "first" }, &found);
    for (found, [_]u32{ 0, 1, 0 }, [_]bool{ false, false, true }) |one, index, on_page| {
        try std.testing.expectEqual(Builder.Found{ .index = index, .on_page = on_page }, one);
    }
}

test "[edge] - [dictionary encoder]: fixed-width values compare by bit pattern" {
    var b: Builder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(false, 8);
    const zero: [8]u8 = @bitCast(@as(f64, 0.0));
    const negative_zero: [8]u8 = @bitCast(@as(f64, -0.0));
    const nan_a: [8]u8 = @bitCast(@as(u64, 0x7ff8_0000_0000_0001));
    const nan_b: [8]u8 = @bitCast(@as(u64, 0x7ff8_0000_0000_0002));
    try std.testing.expectEqual(@as(u32, 0), try indexOf(&b, &zero));
    try std.testing.expectEqual(@as(u32, 1), try indexOf(&b, &negative_zero));
    try std.testing.expectEqual(@as(u32, 2), try indexOf(&b, &nan_a));
    try std.testing.expectEqual(@as(u32, 3), try indexOf(&b, &nan_b));
    try std.testing.expectEqual(@as(u32, 1), try indexOf(&b, &negative_zero));
    try std.testing.expectEqual(@as(usize, 32), b.bytes());
}

test "[unit] - [dictionary]: gathers byte arrays into one buffer" {
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(std.testing.allocator);
    var ends: [3]u32 = undefined;
    // Dictionary "ab", "", "cde"; indices 2, 0, 1 as the first three values of
    // one bit-packed group of width 2 (the group's other values are padding).
    var decoder = try rle.Decoder.init(&.{ 0x03, 0x12, 0x00 }, 2);
    try gatherByteArrays(std.testing.allocator, &.{ 2, 2, 5 }, "abcde", &decoder, &ends, &bytes);
    try std.testing.expectEqualStrings("cdeab", bytes.items);
    try std.testing.expectEqualSlices(u32, &.{ 3, 5, 5 }, &ends);

    // Index 2 is past a two-entry dictionary.
    var short = try rle.Decoder.init(&.{ 0x03, 0x12, 0x00 }, 2);
    try std.testing.expectError(error.CorruptPage, gatherByteArrays(std.testing.allocator, &.{ 2, 2 }, "ab", &short, ends[0..1], &bytes));
}

/// Gathers one bit-packed group of eight indices and checks the bytes and end
/// offsets against a slice of each entry. The dictionary is gathered twice: with
/// `copy_window` spare bytes after it, which takes the fixed-window copy, and without.
fn expectByteGather(dictionary: []const u8, ends: []const u32, indices: [8]u8) !void {
    const gpa = std.testing.allocator;
    var expected: std.ArrayList(u8) = .empty;
    defer expected.deinit(gpa);
    var expected_ends: [8]u32 = undefined;
    for (indices, &expected_ends) |index, *end| {
        const from = if (index == 0) 0 else ends[index - 1];
        try expected.appendSlice(gpa, dictionary[from..ends[index]]);
        end.* = @intCast(expected.items.len);
    }

    var encoded: [9]u8 = undefined;
    encoded[0] = 0x03;
    @memcpy(encoded[1..], &indices);
    var padded: [128]u8 = @splat(0);
    @memcpy(padded[0..dictionary.len], dictionary);
    for ([_][]const u8{ padded[0 .. dictionary.len + copy_window], dictionary }) |source| {
        var decoder = try rle.Decoder.init(&encoded, 8);
        var bytes: std.ArrayList(u8) = .empty;
        defer bytes.deinit(gpa);
        var got_ends: [8]u32 = undefined;
        try gatherByteArrays(gpa, ends, source, &decoder, &got_ends, &bytes);
        try std.testing.expectEqualStrings(expected.items, bytes.items);
        try std.testing.expectEqualSlices(u32, &expected_ends, &got_ends);
    }
}

test "[unit] - [dictionary]: byte arrays gather through fixed windows of 8, 16 and 32 bytes" {
    // Each dictionary's longest entry picks the window; a longer entry takes the per-value copy.
    const short = "a" ++ "bc" ++ "defghijk";
    try expectByteGather(short, &.{ 1, 3, short.len }, .{ 2, 0, 2, 1, 0, 2, 1, 2 });

    const medium = "123456789" ++ "abcdefghijklmnop";
    try expectByteGather(medium, &.{ 9, medium.len }, .{ 1, 0, 1, 1, 0, 0, 1, 0 });

    const long = "ABCDEFGHIJKLMNOPQ" ++ "0123456789abcdefghijklmnopqrstuv";
    try expectByteGather(long, &.{ 17, long.len }, .{ 0, 1, 1, 0, 1, 0, 0, 1 });

    const longer = "q" ++ @as([33]u8, @splat('z'));
    try expectByteGather(longer, &.{ 1, longer.len }, .{ 1, 0, 1, 1, 0, 1, 0, 0 });
}

test "[unit] - [dictionary encoder]: indices decode back through the reader's decoder" {
    // One entry needs no index bits: the width byte is 0, and five zero-width
    // values are one bit-packed group, so the header is (1 << 1) | 1.
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    const zeros: [5]u32 = @splat(0);
    try encodeIndices(&out.writer, &zeros, 1);
    try std.testing.expectEqualSlices(u8, &.{ 0, 3 }, out.written());
    var decoded: [5]u32 = undefined;
    try decodeWritten(out.written(), &decoded);
    try std.testing.expectEqualSlices(u32, &zeros, &decoded);

    // Long runs, a literal stretch, and 300 entries (9 index bits).
    var indices: [700]u32 = undefined;
    for (&indices, 0..) |*index, i| index.* = if (i < 300) 7 else @intCast((i * 37) % 300);
    out.clearRetainingCapacity();
    try encodeIndices(&out.writer, &indices, 300);
    var back: [700]u32 = undefined;
    try decodeWritten(out.written(), &back);
    try std.testing.expectEqualSlices(u32, &indices, &back);
}

/// Decodes indices written by `encodeIndices`: the width byte, then the hybrid runs.
fn decodeWritten(src: []const u8, out: []u32) !void {
    var decoder = try rle.Decoder.init(src[1..], src[0]);
    try decoder.decode(u32, out);
}
