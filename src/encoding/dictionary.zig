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

/// Failures of `Builder.index`: memory, or a value or dictionary that the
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
    /// Where each value of `slots` begins in `plain`.
    starts: std.ArrayList(u32) = .empty,
    /// Open-addressing table of the values that are not numbers. Its length is zero or a
    /// power of two, and at most half of it is used. It is the front of `table`, whose rest
    /// an earlier, larger dictionary left.
    slots: []Slot = &.{},
    table: []Slot = &.{},
    /// The table for numbers, in place of `slots`: each slot holds a value and its index, so
    /// a lookup reads one place in memory. It is the front of `number_table`.
    numbers: []Number = &.{},
    number_table: []Number = &.{},
    takes_numbers: bool = false,
    /// Number of the page whose values are being added, from 1.
    page: u32 = 1,
    byte_array: bool = true,
    width: usize = 0,

    /// Values that a call of `find` takes.
    pub const block = 32;

    /// `key` stands for a value of at most `short_key.width` bytes whole. A longer one has its
    /// hash there, and its bytes are compared in `plain`. `entry` is the value's index plus
    /// one, and zero in an empty slot. `page` is the last page that held the value.
    const Slot = struct { key: u128, len: u32, entry: u32, page: u32 };

    /// `entry` is as in `Slot`.
    const Number = struct { key: u64, entry: u32 };

    pub const Found = struct {
        index: u32,
        /// The value was added before since the last `newPage`.
        on_page: bool,
    };

    pub fn deinit(b: *Builder, allocator: std.mem.Allocator) void {
        b.plain.deinit(allocator);
        b.starts.deinit(allocator);
        allocator.free(b.table);
        allocator.free(b.number_table);
        b.* = undefined;
    }

    /// Empties the dictionary for values of one kind, keeping its capacity.
    /// A fixed-width kind takes `width` bytes per value. With `takes_numbers` the values are
    /// 4 or 8 bytes wide and are added with `addNumbers` alone.
    pub fn reset(b: *Builder, byte_array: bool, width: usize, takes_numbers: bool) void {
        std.debug.assert(!takes_numbers or (!byte_array and (width == 4 or width == 8)));
        b.takes_numbers = takes_numbers;
        b.numbers = b.number_table[0..0];
        b.plain.clearRetainingCapacity();
        b.starts.clearRetainingCapacity();
        // The next value starts a small table, so a column pays for its own values only.
        b.slots = b.table[0..0];
        b.page = 1;
        b.byte_array = byte_array;
        b.width = width;
    }

    /// Starts a page: no value has been added on it.
    pub fn newPage(b: *Builder) void {
        b.page +%= 1;
        if (b.page != 0) return;
        for (b.slots) |*slot| slot.page = 0;
        b.page = 1;
    }

    /// Number of distinct values.
    pub fn len(b: *const Builder) usize {
        return if (b.takes_numbers) b.plain.items.len / b.width else b.starts.items.len;
    }

    /// Bytes of the dictionary page, which the writer bounds.
    pub fn bytes(b: *const Builder) usize {
        return b.plain.items.len;
    }

    /// Writes the index of each of `values` to `indices`, adding the values that are new. A
    /// failed call leaves a part of them added.
    pub fn addNumbers(b: *Builder, comptime Word: type, allocator: std.mem.Allocator, values: []align(1) const Word, indices: []u32) BuildError!void {
        std.debug.assert(b.takes_numbers and @sizeOf(Word) == b.width and values.len == indices.len);
        var at: usize = 0;
        while (at < values.len) {
            const part = values[at..@min(at + block, values.len)];
            const count = b.len();
            if (count + part.len > std.math.maxInt(i32)) return error.PageTooLarge;
            if ((count + part.len) * 2 > b.numbers.len) try b.growNumbers(Word, allocator, count + part.len);
            try b.plain.ensureUnusedCapacity(allocator, part.len * @sizeOf(Word));
            const table = b.numbers;
            const mask = table.len - 1;
            const shift: u6 = @intCast(64 - @as(u7, @ctz(table.len)));
            // Most lookups in a large table miss the cache, so a block's slots are asked for
            // before the first of them is read.
            const far = table.len * @sizeOf(Number) > 256 * 1024;
            var places: [block]usize = undefined;
            for (part, places[0..part.len]) |value, *place| {
                place.* = spread(value) >> shift;
                if (far) @prefetch(&table[place.*], .{});
            }
            for (part, places[0..part.len], indices[at..][0..part.len]) |value, place, *found| {
                var slot = place;
                while (table[slot].entry != 0 and table[slot].key != value) slot = (slot + 1) & mask;
                if (table[slot].entry == 0) {
                    table[slot] = .{ .key = value, .entry = @intCast(b.len() + 1) };
                    b.plain.appendSliceAssumeCapacity(std.mem.asBytes(&value));
                }
                found.* = table[slot].entry - 1;
            }
            at += part.len;
        }
    }

    /// Spreads a number over 64 bits, the highest of which depend on all of its bits.
    fn spread(value: u64) u64 {
        return (value ^ value >> 32) *% 0x9e3779b97f4a7c15;
    }

    /// Gives the table of numbers room for `count` of them, and puts back those it has.
    fn growNumbers(b: *Builder, comptime Word: type, allocator: std.mem.Allocator, count: usize) BuildError!void {
        const size = @max(256, std.math.ceilPowerOfTwo(usize, 2 * count) catch return error.PageTooLarge);
        if (b.number_table.len < size) {
            const table = try allocator.alloc(Number, size);
            allocator.free(b.number_table);
            b.number_table = table;
        }
        const table = b.number_table[0..size];
        bits.fillBytes(std.mem.sliceAsBytes(table), 0);
        const shift: u6 = @intCast(64 - @as(u7, @ctz(size)));
        for (@as([]align(1) const Word, @ptrCast(b.plain.items)), 1..) |value, entry| {
            var slot: usize = spread(value) >> shift;
            while (table[slot].entry != 0) slot = (slot + 1) & (size - 1);
            table[slot] = .{ .key = value, .entry = @intCast(entry) };
        }
        b.numbers = table;
    }

    /// Returns the index of `value`, adding the value when it is new.
    pub fn index(b: *Builder, allocator: std.mem.Allocator, value: []const u8) BuildError!u32 {
        var found: [1]Found = undefined;
        try b.find(allocator, &.{value}, &found);
        return found[0].index;
    }

    /// Finds the index of each of up to `block` values, adding the values that are new, and
    /// whether the page held it already. A failed call leaves a part of them added.
    pub fn find(b: *Builder, allocator: std.mem.Allocator, values: []const []const u8, found: []Found) BuildError!void {
        std.debug.assert(!b.takes_numbers and values.len <= block and values.len == found.len);
        const count = b.starts.items.len;
        if (count + values.len > std.math.maxInt(i32)) return error.PageTooLarge;
        if ((count + values.len) * 2 > b.slots.len) try b.grow(allocator, count + values.len);
        try b.starts.ensureUnusedCapacity(allocator, values.len);
        const table = b.slots;
        const mask = table.len - 1;
        const far = table.len * @sizeOf(Slot) > 256 * 1024;
        var keys: [block]u128 = undefined;
        var places: [block]usize = undefined;
        for (values, keys[0..values.len], places[0..values.len]) |value, *key, *place| {
            std.debug.assert(b.byte_array or value.len == b.width);
            if (value.len > std.math.maxInt(i32)) return error.PageTooLarge;
            key.* = keyOf(value);
            place.* = @as(usize, @truncate(hashOf(key.*, value.len))) & mask;
            if (far) @prefetch(&table[place.*], .{});
        }
        for (values, keys[0..values.len], places[0..values.len], found) |value, key, place, *result| {
            var slot = &table[place];
            var at = place;
            while (slot.entry != 0) {
                if (slot.key == key and slot.len == value.len and (value.len <= short_key.width or std.mem.eql(u8, b.plain.items[b.starts.items[slot.entry - 1]..][0..value.len], value))) break;
                at = (at + 1) & mask;
                slot = &table[at];
            }
            if (slot.entry == 0) {
                const start = try b.append(allocator, value);
                slot.* = .{ .key = key, .len = @intCast(value.len), .entry = @intCast(b.starts.items.len + 1), .page = b.page };
                b.starts.appendAssumeCapacity(start);
                result.* = .{ .index = slot.entry - 1, .on_page = false };
            } else {
                result.* = .{ .index = slot.entry - 1, .on_page = slot.page == b.page };
                slot.page = b.page;
            }
        }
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
    fn hashOf(key: u128, length: usize) u64 {
        const high = @as(u64, @truncate(key >> 64)) ^ 0xa0761d6478bd642f;
        const low = @as(u64, @truncate(key)) ^ 0xe7037ed1a0b428db ^ length;
        const product = @as(u128, high) * low;
        return @as(u64, @truncate(product)) ^ @as(u64, @truncate(product >> 64));
    }

    /// Gives the table room for `count` values, and puts back those it has. Their pages are
    /// forgotten: a value counts as new on the page once more. Allocates before changing
    /// anything.
    fn grow(b: *Builder, allocator: std.mem.Allocator, count: usize) BuildError!void {
        const size = @max(64, std.math.ceilPowerOfTwo(usize, 2 * count) catch return error.PageTooLarge);
        if (b.table.len < size) {
            const table = try allocator.alloc(Slot, size);
            allocator.free(b.table);
            b.table = table;
        }
        const slots = b.table[0..size];
        bits.fillBytes(std.mem.sliceAsBytes(slots), 0);
        for (b.starts.items, 1..) |start, entry| {
            const length = if (b.byte_array) std.mem.readInt(u32, b.plain.items[start - 4 ..][0..4], .little) else b.width;
            const key = keyOf(b.plain.items[start..][0..length]);
            var slot = @as(usize, @truncate(hashOf(key, length))) & (size - 1);
            while (slots[slot].entry != 0) slot = (slot + 1) & (size - 1);
            slots[slot] = .{ .key = key, .len = @intCast(length), .entry = @intCast(entry), .page = 0 };
        }
        b.slots = slots;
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

test "[unit] - [dictionary encoder]: entries follow first use and repeats share an index" {
    var b: Builder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(true, 0, false);
    try std.testing.expectEqual(@as(u32, 0), try b.index(std.testing.allocator, "ab"));
    try std.testing.expectEqual(@as(u32, 1), try b.index(std.testing.allocator, ""));
    try std.testing.expectEqual(@as(u32, 0), try b.index(std.testing.allocator, "ab"));
    try std.testing.expectEqual(@as(u32, 2), try b.index(std.testing.allocator, "cde"));
    try std.testing.expectEqual(@as(usize, 3), b.len());
    // Each entry is its length as four little-endian bytes, then its bytes.
    try std.testing.expectEqualSlices(u8, &.{ 2, 0, 0, 0, 'a', 'b', 0, 0, 0, 0, 3, 0, 0, 0, 'c', 'd', 'e' }, b.plain.items);
}

test "[property] - [dictionary encoder]: numbers get the indices that single values get" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var numbers: Builder = .{};
    defer numbers.deinit(gpa);
    var single: Builder = .{};
    defer single.deinit(gpa);
    inline for (.{ u32, u64, u32, u64 }, 0..) |Word, round| {
        numbers.reset(false, @sizeOf(Word), true);
        single.reset(false, @sizeOf(Word), false);
        // Few distinct values, then many, some of which share their low or high half.
        const distinct: u64 = if (round < 2) 40 else 9000;
        for (0..12) |_| {
            var values: [700]Word = undefined;
            const count = random.uintAtMost(usize, values.len);
            for (values[0..count]) |*value| {
                const pick = random.uintLessThan(u64, distinct);
                value.* = @truncate(if (random.boolean()) pick else pick << (@bitSizeOf(Word) / 2) | 1);
            }
            var indices: [700]u32 = undefined;
            try numbers.addNumbers(Word, gpa, values[0..count], indices[0..count]);
            for (values[0..count], indices[0..count]) |value, found| try std.testing.expectEqual(try single.index(gpa, std.mem.asBytes(&value)), found);
        }
        try std.testing.expectEqual(single.len(), numbers.len());
        try std.testing.expectEqualSlices(u8, single.plain.items, numbers.plain.items);
    }
}

test "[unit] - [dictionary encoder]: the table grows and every value keeps its index" {
    var b: Builder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(true, 0, false);
    for (0..2000) |i| {
        var text: [16]u8 = undefined;
        const value = try std.fmt.bufPrint(&text, "value-{d}", .{i});
        try std.testing.expectEqual(@as(u32, @intCast(i)), try b.index(std.testing.allocator, value));
    }
    for (0..2000) |i| {
        var text: [16]u8 = undefined;
        const value = try std.fmt.bufPrint(&text, "value-{d}", .{i});
        try std.testing.expectEqual(@as(u32, @intCast(i)), try b.index(std.testing.allocator, value));
    }
    try std.testing.expectEqual(@as(usize, 2000), b.len());
}

test "[edge] - [dictionary encoder]: fixed-width values compare by bit pattern" {
    var b: Builder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(false, 8, false);
    const zero: [8]u8 = @bitCast(@as(f64, 0.0));
    const negative_zero: [8]u8 = @bitCast(@as(f64, -0.0));
    const nan_a: [8]u8 = @bitCast(@as(u64, 0x7ff8_0000_0000_0001));
    const nan_b: [8]u8 = @bitCast(@as(u64, 0x7ff8_0000_0000_0002));
    try std.testing.expectEqual(@as(u32, 0), try b.index(std.testing.allocator, &zero));
    try std.testing.expectEqual(@as(u32, 1), try b.index(std.testing.allocator, &negative_zero));
    try std.testing.expectEqual(@as(u32, 2), try b.index(std.testing.allocator, &nan_a));
    try std.testing.expectEqual(@as(u32, 3), try b.index(std.testing.allocator, &nan_b));
    try std.testing.expectEqual(@as(u32, 1), try b.index(std.testing.allocator, &negative_zero));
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
