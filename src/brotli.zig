//! Decodes and encodes Brotli streams (RFC 7932) for the Parquet BROTLI codec
//! with the system libbrotlidec and libbrotlienc, which build.zig links. The
//! library holds the static dictionary and its state is allocated by it, outside
//! the reader's allocator.
//!
//! Malformed or truncated input, and bytes after the stream, return
//! `error.CorruptCompressedData`. A stream whose output differs from the
//! declared page size returns `error.DecompressedSizeMismatch`.

const std = @import("std");
const compat = @import("compat.zig");

pub const Error = error{
    CorruptCompressedData,
    DecompressedSizeMismatch,
    OutOfMemory,
};

// Brotli streams are decoded by libbrotlidec (linked by build.zig).
const State = opaque {};
extern fn BrotliDecoderCreateInstance(alloc: ?*anyopaque, free: ?*anyopaque, opaque_data: ?*anyopaque) ?*State;
extern fn BrotliDecoderDestroyInstance(state: *State) void;
extern fn BrotliDecoderDecompressStream(
    state: *State,
    available_in: *usize,
    next_in: *?[*]const u8,
    available_out: *usize,
    next_out: *?[*]u8,
    total_out: ?*usize,
) c_int;
const result_error = 0;
const result_success = 1;
const result_needs_more_input = 2;
const result_needs_more_output = 3;

// Brotli streams are encoded by libbrotlienc (linked by build.zig).
extern fn BrotliEncoderCompress(quality: c_int, lgwin: c_int, mode: c_int, input_size: usize, input: [*]const u8, encoded_size: *usize, encoded: [*]u8) c_int;
extern fn BrotliEncoderMaxCompressedSize(input_size: usize) usize;
/// The window and mode the writer encodes with: the library default window and
/// the generic (not text or font) model.
const encoder_window = 22;
const encoder_mode_generic = 0;

pub const EncodeError = error{ OutputTooSmall, CompressionFailed };

/// An upper bound on the stream for `len` input bytes, or zero when `len` is too large.
pub fn maxCompressedSize(len: usize) usize {
    return BrotliEncoderMaxCompressedSize(len);
}

/// Writes one Brotli stream of `src` at `quality` into `dst` and returns its
/// length. `dst` must hold `maxCompressedSize(src.len)` bytes.
pub fn encode(src: []const u8, dst: []u8, quality: i32) EncodeError!usize {
    var size = dst.len;
    if (BrotliEncoderCompress(quality, encoder_window, encoder_mode_generic, src.len, src.ptr, &size, dst.ptr) == 0) return error.CompressionFailed;
    return size;
}

/// Decodes one Brotli stream into `dst`, which must hold exactly the page's
/// uncompressed size.
pub fn decode(src: []const u8, dst: []u8) Error!void {
    if (src.len == 0) return error.CorruptCompressedData;
    const state = BrotliDecoderCreateInstance(null, null, null) orelse return error.OutOfMemory;
    defer BrotliDecoderDestroyInstance(state);
    var next_in: ?[*]const u8 = src.ptr;
    var available_in: usize = src.len;
    var written: usize = 0;
    // Once `dst` is full, a one-byte spare buffer tells extra output (a size
    // mismatch) apart from the end of the stream.
    var spare: [1]u8 = undefined;
    while (true) {
        const room = dst[written..];
        const out: []u8 = if (room.len > 0) room else &spare;
        var available_out: usize = out.len;
        var next_out: ?[*]u8 = out.ptr;
        const result = BrotliDecoderDecompressStream(state, &available_in, &next_in, &available_out, &next_out, null);
        const produced = out.len - available_out;
        if (room.len > 0) {
            written += produced;
        } else if (produced > 0) {
            return error.DecompressedSizeMismatch;
        }
        switch (result) {
            result_success => break,
            result_needs_more_output => if (room.len == 0 and produced == 0) return error.CorruptCompressedData,
            result_needs_more_input, result_error => return error.CorruptCompressedData,
            else => return error.CorruptCompressedData,
        }
    }
    if (available_in != 0) return error.CorruptCompressedData;
    if (written != dst.len) return error.DecompressedSizeMismatch;
}

test "[unit] - [brotli]: decodes the empty stream" {
    var out: [0]u8 = undefined;
    try decode(&.{6}, &out);
}

test "[unit] - [brotli]: decodes a stream of repeated bytes" {
    // PyArrow's Brotli compression of "ababab" (6 bytes).
    const stream = [_]u8{ 139, 2, 128, 97, 98, 97, 98, 97, 98, 3 };
    var out: [6]u8 = undefined;
    try decode(&stream, &out);
    try std.testing.expectEqualStrings("ababab", &out);
}

test "[property] - [brotli]: every truncation of a valid stream is corrupt" {
    const stream = [_]u8{ 139, 2, 128, 97, 98, 97, 98, 97, 98, 3 };
    var out: [6]u8 = undefined;
    for (0..stream.len) |end| {
        try std.testing.expectError(error.CorruptCompressedData, decode(stream[0..end], &out));
    }
}

test "[failure] - [brotli]: rejects an empty input and bytes after the stream" {
    var out: [6]u8 = undefined;
    try std.testing.expectError(error.CorruptCompressedData, decode(&.{}, &out));
    const stream = [_]u8{ 139, 2, 128, 97, 98, 97, 98, 97, 98, 3 };
    try std.testing.expectError(error.CorruptCompressedData, decode(&(stream ++ [_]u8{0}), &out));
    try std.testing.expectError(error.CorruptCompressedData, decode(&.{ 6, 0 }, out[0..0]));
}

test "[failure] - [brotli]: rejects output that differs from the declared size" {
    const stream = [_]u8{ 139, 2, 128, 97, 98, 97, 98, 97, 98, 3 };
    var out: [6]u8 = undefined;
    try std.testing.expectError(error.DecompressedSizeMismatch, decode(&stream, out[0..5]));
    var long: [7]u8 = undefined;
    try std.testing.expectError(error.DecompressedSizeMismatch, decode(&stream, &long));
}

test "[unit] - [brotli]: encodes streams that decode to their input at every quality" {
    const text = comptime compat.repeatSlice("abcabcabc", 50);
    var packed_bytes: [text.len + 64]u8 = undefined;
    var out: [text.len]u8 = undefined;
    for ([_]i32{ 0, 5, 11 }) |quality| {
        const len = try encode(text, &packed_bytes, quality);
        try decode(packed_bytes[0..len], &out);
        try std.testing.expectEqualStrings(text, &out);
    }
}
