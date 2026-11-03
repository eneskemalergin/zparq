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

/// Indices decoded per call of the index decoder by `gatherByteArrays`.
pub const BLOCK = 1024;

/// Gathers `ends.len` byte arrays from a dictionary stored as end offsets plus
/// bytes, taking their indices from `decoder` one block at a time. Each block
/// sizes its reservation from the entry lengths, then copies the entries.
/// Appends the values to `bytes` and writes their end offsets to `ends`.
pub fn gatherByteArrays(
    allocator: std.mem.Allocator,
    dictionary_ends: []const u32,
    dictionary_bytes: []const u8,
    decoder: *rle.Decoder,
    ends: []u32,
    bytes: *std.ArrayList(u8),
) Error!void {
    var indices: [BLOCK]u32 = undefined;
    var done: usize = 0;
    while (done < ends.len) {
        const n = @min(BLOCK, ends.len - done);
        const block = indices[0..n];
        try decoder.decode(u32, block);
        // One comparison of the block's largest index replaces a check per value.
        var largest: u32 = 0;
        for (block) |index| largest = @max(largest, index);
        if (largest >= dictionary_ends.len) return error.CorruptPage;
        var total: usize = 0;
        for (block) |index| total += entryLength(dictionary_ends, index);
        const start = bytes.items.len;
        if (total > std.math.maxInt(u32) - start) return error.CorruptPage;
        try bytes.ensureUnusedCapacity(allocator, total);
        const region = bytes.addManyAsSliceAssumeCapacity(total);
        var written: usize = 0;
        for (block, ends[done..][0..n]) |index, *end| {
            const from = if (index == 0) 0 else dictionary_ends[index - 1];
            const value = dictionary_bytes[from..dictionary_ends[index]];
            plain.copyBytes(region[written..][0..value.len], value);
            written += value.len;
            end.* = @intCast(start + written);
        }
        done += n;
    }
}

fn entryLength(ends: []const u32, index: u32) usize {
    const from = if (index == 0) 0 else ends[index - 1];
    return ends[index] - from;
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
