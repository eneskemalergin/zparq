//! Body compression of Arrow IPC record and dictionary batches.
//!
//! Each buffer is compressed alone and written behind an 8-byte little-endian
//! uncompressed length. A buffer that does not shrink is stored as it is behind
//! the length -1. A zero-length buffer has no prefix. The codecs are the system
//! libraries that page compression already links: LZ4 frames and Zstandard.

const std = @import("std");
const format = @import("format.zig");

pub const EncodeError = error{ OutOfMemory, CompressionFailed };
pub const DecodeError = error{ OutOfMemory, InvalidBody, BodyTooLarge };

/// Zstandard level of written buffers: the fastest level, since each buffer is
/// compressed once, as the batch is written.
const zstd_level = 1;

const stored: i64 = -1;

extern fn ZSTD_compress(dst: [*]u8, dst_capacity: usize, src: [*]const u8, src_size: usize, level: c_int) usize;
extern fn ZSTD_compressBound(src_size: usize) usize;
extern fn ZSTD_decompress(dst: [*]u8, dst_capacity: usize, src: [*]const u8, compressed_size: usize) usize;
extern fn ZSTD_isError(code: usize) c_uint;
extern fn LZ4F_compressFrame(dst: [*]u8, dst_capacity: usize, src: [*]const u8, src_size: usize, preferences: ?*const anyopaque) usize;
extern fn LZ4F_compressFrameBound(src_size: usize, preferences: ?*const anyopaque) usize;
extern fn LZ4F_createDecompressionContext(context: *?*anyopaque, version: c_uint) usize;
extern fn LZ4F_freeDecompressionContext(context: ?*anyopaque) usize;
extern fn LZ4F_decompress(context: ?*anyopaque, dst: [*]u8, dst_size: *usize, src: [*]const u8, src_size: *usize, options: ?*const anyopaque) usize;
extern fn LZ4F_isError(code: usize) c_uint;

/// The LZ4 frame API version the library's headers name: LZ4F_VERSION.
const lz4f_version = 100;

fn compressBound(codec: format.BodyCodec, length: usize) usize {
    return switch (codec) {
        .zstd => ZSTD_compressBound(length),
        .lz4_frame => LZ4F_compressFrameBound(length, null),
    };
}

/// Compresses `src` into `dst`, which holds at least `compressBound`, and returns
/// the compressed size.
fn compressInto(codec: format.BodyCodec, dst: []u8, src: []const u8) EncodeError!usize {
    const size = switch (codec) {
        .zstd => ZSTD_compress(dst.ptr, dst.len, src.ptr, src.len, zstd_level),
        .lz4_frame => LZ4F_compressFrame(dst.ptr, dst.len, src.ptr, src.len, null),
    };
    const failed = switch (codec) {
        .zstd => ZSTD_isError(size) != 0,
        .lz4_frame => LZ4F_isError(size) != 0,
    };
    if (failed) return error.CompressionFailed;
    return size;
}

/// Decompresses `src` into `dst`, which must be filled exactly.
fn decompressInto(codec: format.BodyCodec, dst: []u8, src: []const u8) DecodeError!void {
    switch (codec) {
        .zstd => {
            const size = ZSTD_decompress(dst.ptr, dst.len, src.ptr, src.len);
            if (ZSTD_isError(size) != 0 or size != dst.len) return error.InvalidBody;
        },
        .lz4_frame => try decompressFrame(dst, src),
    }
}

/// Decodes one LZ4 frame, which must end exactly at the end of `src` and fill `dst`.
fn decompressFrame(dst: []u8, src: []const u8) DecodeError!void {
    var context: ?*anyopaque = null;
    if (LZ4F_createDecompressionContext(&context, lz4f_version) != 0) return error.OutOfMemory;
    defer _ = LZ4F_freeDecompressionContext(context);
    var written: usize = 0;
    var consumed: usize = 0;
    while (true) {
        var out_size: usize = dst.len - written;
        var in_size: usize = src.len - consumed;
        const hint = LZ4F_decompress(context, dst[written..].ptr, &out_size, src[consumed..].ptr, &in_size, null);
        if (LZ4F_isError(hint) != 0) return error.InvalidBody;
        written += out_size;
        consumed += in_size;
        if (hint == 0) break;
        // Output is full, or input is spent, and the frame has more to give.
        if (out_size == 0 and in_size == 0) return error.InvalidBody;
    }
    if (written != dst.len or consumed != src.len) return error.InvalidBody;
}

/// Compresses the buffers of a body in place of their bytes. `pieces` is
/// replaced by the encoded pieces, which live in `scratch` and are freed with it.
pub fn encodePieces(allocator: std.mem.Allocator, codec: format.BodyCodec, pieces: [][]const u8, scratch: *std.ArrayList([]u8)) EncodeError!void {
    for (pieces) |*piece| {
        if (piece.len == 0) continue;
        const bound = @max(compressBound(codec, piece.len), piece.len);
        // The slot is reserved before the buffer exists, so no failure can leave the buffer unowned.
        try scratch.ensureUnusedCapacity(allocator, 1);
        const out = try allocator.alloc(u8, 8 + bound);
        scratch.appendAssumeCapacity(out);
        const size = compressInto(codec, out[8..], piece.*) catch |err| switch (err) {
            error.CompressionFailed => null,
            else => return err,
        };
        if (size) |compressed| if (compressed < piece.len) {
            std.mem.writeInt(i64, out[0..8], @intCast(piece.len), .little);
            piece.* = out[0 .. 8 + compressed];
            continue;
        };
        std.mem.writeInt(i64, out[0..8], stored, .little);
        @memcpy(out[8..][0..piece.len], piece.*);
        piece.* = out[0 .. 8 + piece.len];
    }
}

/// Decodes the buffers of a compressed body into one new aligned body. Each span
/// is rewritten to name its decoded bytes. The decoded size of all buffers is
/// checked against `limit` before anything is allocated.
pub fn decodeBody(allocator: std.mem.Allocator, codec: format.BodyCodec, compressed: []const u8, spans: []format.BufferSpan, limit: usize) DecodeError![]align(8) u8 {
    var total: usize = 0;
    for (spans) |span| {
        const size = try storedSize(compressed, span);
        if (size.length == 0) continue;
        total = std.mem.alignForward(usize, total, 8);
        total = std.math.add(usize, total, size.length) catch return error.BodyTooLarge;
        if (total > limit) return error.BodyTooLarge;
    }
    const bytes = try allocator.alignedAlloc(u8, .@"8", total);
    errdefer allocator.free(bytes);
    var position: usize = 0;
    for (spans) |*span| {
        const size = try storedSize(compressed, span.*);
        if (size.length == 0) {
            span.* = .{ .offset = 0, .length = 0 };
            continue;
        }
        position = std.mem.alignForward(usize, position, 8);
        const out = bytes[position..][0..size.length];
        const body = compressed[size.start..size.end];
        if (size.stored) {
            @memcpy(out, body);
        } else {
            try decompressInto(codec, out, body);
        }
        span.* = .{ .offset = @intCast(position), .length = @intCast(size.length) };
        position += size.length;
    }
    return bytes;
}

const Stored = struct {
    /// The bytes of the encoded buffer, after the prefix when it has one.
    start: usize,
    end: usize,
    /// The decoded length.
    length: usize,
    stored: bool,
};

/// Reads the prefix of the buffer at `span`, after checking that the buffer lies
/// inside the body.
fn storedSize(compressed: []const u8, span: format.BufferSpan) DecodeError!Stored {
    if (span.offset < 0 or span.length < 0) return error.InvalidBody;
    const offset: usize = @intCast(span.offset);
    const length: usize = @intCast(span.length);
    const end = std.math.add(usize, offset, length) catch return error.InvalidBody;
    if (end > compressed.len) return error.InvalidBody;
    if (length == 0) return .{ .start = offset, .end = offset, .length = 0, .stored = true };
    if (length < 8) return error.InvalidBody;
    const prefix = std.mem.readInt(i64, compressed[offset..][0..8], .little);
    if (prefix == stored) return .{ .start = offset + 8, .end = end, .length = length - 8, .stored = true };
    if (prefix < 0) return error.InvalidBody;
    return .{ .start = offset + 8, .end = end, .length = @intCast(prefix), .stored = false };
}
