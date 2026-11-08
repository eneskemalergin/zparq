//! Decodes dictionary-encoded data pages: a one-byte bit width followed by
//! RLE/bit-packed hybrid indices into the chunk's dictionary page.
//!
//! An index at or past the end of the dictionary returns
//! `error.CorruptPage`.

const std = @import("std");

const plain = @import("plain.zig");
const rle = @import("../rle.zig");

pub const Error = error{ CorruptPage, OutOfMemory };

/// Decodes `out.len` indices from a data page's value bytes.
pub fn decodeIndices(src: []const u8, out: []u32) Error!void {
    if (out.len == 0) return;
    if (src.len == 0) return error.CorruptPage;
    var decoder = try rle.Decoder.init(src[1..], src[0]);
    try decoder.decode(u32, out);
}

pub fn gather(comptime T: type, dictionary: []const T, indices: []const u32, out: []T) Error!void {
    std.debug.assert(indices.len == out.len);
    for (indices, out) |index, *slot| {
        if (index >= dictionary.len) return error.CorruptPage;
        slot.* = dictionary[index];
    }
}

/// Gathers fixed-width byte values of `width` bytes.
pub fn gatherFixedBytes(dictionary: []const u8, width: usize, indices: []const u32, out: []u8) Error!void {
    std.debug.assert(out.len == indices.len * width);
    const entries = if (width == 0) 0 else dictionary.len / width;
    for (indices, 0..) |index, i| {
        if (index >= entries) return error.CorruptPage;
        @memcpy(out[i * width ..][0..width], dictionary[index * width ..][0..width]);
    }
}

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
pub const BLOCK = 1024;

/// Where a dictionary entry's bytes are: an offset into the dictionary's bytes,
/// and its length.
const Span = struct { from: u32, len: u32 };

/// Bytes read from an entry's start by the windowed copy of `gatherByteArrays`.
/// An entry of at most this length is copied whole; the bytes past its end
/// are overwritten by the next entry or left in the spare capacity.
pub const WINDOW = 32;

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
/// A block whose entries are all at most `WINDOW` bytes, and whose window
/// reads stay inside `dictionary_bytes`, copies each entry as one fixed
/// window, so no entry takes a length-dependent path. `dictionary_bytes` may
/// hold capacity past its last entry for those reads: the caller passes the
/// dictionary's allocated slice, at least `WINDOW` bytes longer than its entries.
pub fn gatherByteArrays(
    allocator: std.mem.Allocator,
    dictionary_ends: []const u32,
    dictionary_bytes: []const u8,
    decoder: *rle.Decoder,
    ends: []u32,
    bytes: *std.ArrayList(u8),
) Error!void {
    var indices: [BLOCK]u32 = undefined;
    var spans: [BLOCK]Span = undefined;
    var done: usize = 0;
    while (done < ends.len) {
        const n = @min(BLOCK, ends.len - done);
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
        if (longest <= WINDOW and @as(usize, last_from) + WINDOW <= dictionary_bytes.len) {
            try bytes.ensureUnusedCapacity(allocator, total + WINDOW);
            const region = bytes.addManyAsSliceAssumeCapacity(total + WINDOW);
            const ends_block = ends[done..][0..n];
            // The narrowest window that holds the block's longest entry, so short
            // values write few bytes beyond their own.
            if (longest <= 8) {
                copyWindows(8, region, dictionary_bytes, spans[0..n], ends_block, start);
            } else if (longest <= 16) {
                copyWindows(16, region, dictionary_bytes, spans[0..n], ends_block, start);
            } else {
                copyWindows(WINDOW, region, dictionary_bytes, spans[0..n], ends_block, start);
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
    entries: std.ArrayList(Entry) = .empty,
    /// Open-addressing table holding entry index plus one; zero is empty. Its
    /// length is zero or a power of two, and at most half of it is used.
    slots: []u32 = &.{},
    byte_array: bool = true,
    width: usize = 0,

    const Entry = struct { start: usize, len: usize, hash: u64 };

    pub fn deinit(b: *Builder, allocator: std.mem.Allocator) void {
        b.plain.deinit(allocator);
        b.entries.deinit(allocator);
        allocator.free(b.slots);
        b.* = undefined;
    }

    /// Empties the dictionary for values of one kind, keeping its capacity.
    /// A fixed-width kind takes `width` bytes per value.
    pub fn reset(b: *Builder, byte_array: bool, width: usize) void {
        b.plain.clearRetainingCapacity();
        b.entries.clearRetainingCapacity();
        @memset(b.slots, 0);
        b.byte_array = byte_array;
        b.width = width;
    }

    /// Number of distinct values.
    pub fn len(b: *const Builder) usize {
        return b.entries.items.len;
    }

    /// Bytes of the dictionary page, which the writer bounds.
    pub fn bytes(b: *const Builder) usize {
        return b.plain.items.len;
    }

    /// Returns the index of `value`, adding the value when it is new. A failed
    /// call leaves the dictionary as it was.
    pub fn index(b: *Builder, allocator: std.mem.Allocator, value: []const u8) BuildError!u32 {
        std.debug.assert(b.byte_array or value.len == b.width);
        if (b.slots.len == 0 or (b.entries.items.len + 1) * 2 > b.slots.len) try b.grow(allocator);
        const hash = std.hash.Wyhash.hash(0, value);
        const mask: u64 = b.slots.len - 1;
        var slot: usize = @intCast(hash & mask);
        while (b.slots[slot] != 0) : (slot = (slot + 1) & @as(usize, @intCast(mask))) {
            const entry = b.entries.items[b.slots[slot] - 1];
            if (entry.hash == hash and std.mem.eql(u8, b.plain.items[entry.start..][0..entry.len], value)) return b.slots[slot] - 1;
        }
        const position = b.entries.items.len;
        if (position >= std.math.maxInt(i32)) return error.PageTooLarge;
        const prefix: usize = if (b.byte_array) 4 else 0;
        if (b.byte_array and value.len > std.math.maxInt(i32)) return error.PageTooLarge;
        try b.plain.ensureUnusedCapacity(allocator, prefix + value.len);
        try b.entries.ensureUnusedCapacity(allocator, 1);
        const start = b.plain.items.len;
        if (b.byte_array) {
            var length: [4]u8 = undefined;
            std.mem.writeInt(u32, &length, @intCast(value.len), .little);
            b.plain.appendSliceAssumeCapacity(&length);
        }
        b.plain.appendSliceAssumeCapacity(value);
        b.entries.appendAssumeCapacity(.{ .start = start + prefix, .len = value.len, .hash = hash });
        b.slots[slot] = @intCast(position + 1);
        return @intCast(position);
    }

    /// Doubles the table, or sizes it for the first entries, and reinserts the
    /// entries. Allocates before changing anything.
    fn grow(b: *Builder, allocator: std.mem.Allocator) BuildError!void {
        const needed = std.math.mul(usize, b.entries.items.len + 1, 2) catch return error.PageTooLarge;
        const size = @max(16, std.math.ceilPowerOfTwo(usize, needed) catch return error.PageTooLarge);
        const slots = try allocator.alloc(u32, size);
        @memset(slots, 0);
        const mask: u64 = size - 1;
        for (b.entries.items, 0..) |entry, i| {
            var slot: usize = @intCast(entry.hash & mask);
            while (slots[slot] != 0) slot = (slot + 1) & @as(usize, @intCast(mask));
            slots[slot] = @intCast(i + 1);
        }
        allocator.free(b.slots);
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
    b.reset(true, 0);
    try std.testing.expectEqual(@as(u32, 0), try b.index(std.testing.allocator, "ab"));
    try std.testing.expectEqual(@as(u32, 1), try b.index(std.testing.allocator, ""));
    try std.testing.expectEqual(@as(u32, 0), try b.index(std.testing.allocator, "ab"));
    try std.testing.expectEqual(@as(u32, 2), try b.index(std.testing.allocator, "cde"));
    try std.testing.expectEqual(@as(usize, 3), b.len());
    // Each entry is its length as four little-endian bytes, then its bytes.
    try std.testing.expectEqualSlices(u8, &.{ 2, 0, 0, 0, 'a', 'b', 0, 0, 0, 0, 3, 0, 0, 0, 'c', 'd', 'e' }, b.plain.items);
}

test "[unit] - [dictionary encoder]: the table grows and every value keeps its index" {
    var b: Builder = .{};
    defer b.deinit(std.testing.allocator);
    b.reset(true, 0);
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
    b.reset(false, 8);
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

test "[unit] - [dictionary encoder]: indices decode back through the reader's decoder" {
    // One entry needs no index bits: the width byte is 0, and five zero-width
    // values are one bit-packed group, so the header is (1 << 1) | 1.
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    const zeros: [5]u32 = @splat(0);
    try encodeIndices(&out.writer, &zeros, 1);
    try std.testing.expectEqualSlices(u8, &.{ 0, 3 }, out.written());
    var decoded: [5]u32 = undefined;
    try decodeIndices(out.written(), &decoded);
    try std.testing.expectEqualSlices(u32, &zeros, &decoded);

    // Long runs, a literal stretch, and 300 entries (9 index bits).
    var indices: [700]u32 = undefined;
    for (&indices, 0..) |*index, i| index.* = if (i < 300) 7 else @intCast((i * 37) % 300);
    out.clearRetainingCapacity();
    try encodeIndices(&out.writer, &indices, 300);
    var back: [700]u32 = undefined;
    try decodeIndices(out.written(), &back);
    try std.testing.expectEqualSlices(u32, &indices, &back);
}

test "[unit] - [dictionary]: gathers values through RLE and bit-packed indices" {
    // Bit width 2; RLE run of three 1s; one bit-packed group 0,2,1,0,...
    var indices: [6]u32 = undefined;
    try decodeIndices(&.{ 2, 0x06, 0x01, 0x03, 0x18, 0x00 }, &indices);
    try std.testing.expectEqualSlices(u32, &.{ 1, 1, 1, 0, 2, 1 }, &indices);

    var out: [6]i64 = undefined;
    try gather(i64, &.{ 10, 20, 30 }, &indices, &out);
    try std.testing.expectEqualSlices(i64, &.{ 20, 20, 20, 10, 30, 20 }, &out);
    try std.testing.expectError(error.CorruptPage, gather(i64, &.{ 10, 20 }, &indices, &out));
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
/// `WINDOW` spare bytes after it, which takes the fixed-window copy, and without.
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
    for ([_][]const u8{ padded[0 .. dictionary.len + WINDOW], dictionary }) |source| {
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
